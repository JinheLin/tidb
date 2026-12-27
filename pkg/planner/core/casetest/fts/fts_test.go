// Copyright 2024 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package fts

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/planner/core/rule"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
)

func runFTSExplainCases(t *testing.T, tk *testkit.TestKit, caseName string) {
	var input []string
	var output []struct {
		SQL  string
		Plan []string
		Warn []string
	}
	integrationSuiteData := GetFTSIndexSuiteData()
	integrationSuiteData.LoadTestCasesByName(caseName, t, &input, &output)
	for i, sql := range input {
		testdata.OnRecord(func() {
			output[i].SQL = sql
			output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows())
			output[i].Warn = testdata.ConvertSQLWarnToStrings(tk.Session().GetSessionVars().StmtCtx.GetWarnings())
		})
		tk.MustQuery(sql).Check(testkit.Rows(output[i].Plan...))
		require.Equal(t, output[i].Warn, testdata.ConvertSQLWarnToStrings(tk.Session().GetSessionVars().StmtCtx.GetWarnings()))
	}
}

func TestTiFlashFTSIndexWhere(t *testing.T) {
	setupStarterFTSTest(t)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(1)`))
	defer func() {
		err := failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess")
		require.NoError(t, err)
	}()

	store := testkit.CreateMockStoreWithSchemaLease(t, 1*time.Second, mockstore.WithMockTiFlash(2))

	tk := testkit.NewTestKit(t, store)

	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	defer func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	}()

	tk.MustExec("use test")
	tk.MustExec(`create table t1(
		id INT PRIMARY KEY, title TEXT, body TEXT,
		FULLTEXT KEY (title),
		FULLTEXT KEY (body)
	)`)
	tk.MustExec("insert into t1 values (1, 'this is title', 'this is body')")
	dom := domain.GetDomain(tk.Session())
	testkit.SetTiFlashReplica(t, dom, "test", "t1")
	t.Run("score projection over an empty result", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		const query = "select id, fts_match_word('hello', title) as score from t1 where "
		const match = "fts_match_word('hello', title)"
		for _, predicate := range []string{match + " and false", "1 = 0 and " + match, match + " and null"} {
			rs, err := tk.Exec(query + predicate)
			require.NoError(t, err)
			fields := rs.Fields()
			tk.ResultSetToResult(rs, predicate).Check(testkit.Rows())
			require.Len(t, fields, 2)
			require.Equal(t, "id", fields[0].ColumnAsName.O)
			require.Equal(t, "score", fields[1].ColumnAsName.O)
			require.Equal(t, expression.NewFTSScoreFieldType().GetType(), fields[1].Column.GetType())
		}
		for _, predicate := range []string{
			"false",
			"fts_match_word('other', title) and false",
			"false and fts_match_word('hello', body)",
			match + " and fts_match_word('other', body) and false",
			"(" + match + " or id = 1) and false",
		} {
			tk.MustContainErrMsg(query+predicate, "matching 'FTS_MATCH_WORD()' in WHERE")
		}
	})
	t.Run("word options in a single scored match", func(t *testing.T) {
		const fuzzy = "fts_match_word('starter', title, distance => 2)"
		const exact = "fts_match_word('starter', title)"
		const query = "select id, " + fuzzy + " from t1 where "
		tk.MustQuery(query + fuzzy + " and false").Check(testkit.Rows())
		tk.MustContainErrMsg(query+exact+" and false", "matching 'FTS_MATCH_WORD()' in WHERE")
		tk.MustContainErrMsg("explain select id from t1 where "+exact+" order by "+fuzzy+" desc limit 5", "must match the one in WHERE")
		tk.MustQuery("explain " + query + fuzzy + " limit 5")
		explain := tk.Session().GetSessionVars().StmtCtx.GetPlan().(*core.Explain)
		for _, op := range core.FlattenPhysicalPlan(explain.TargetPlan, false).Main {
			if scan, ok := op.Origin.(*physicalop.PhysicalTableScan); ok {
				require.Contains(t, scan.ExplainInfo(), "starter IN test.t1.title WITH PARSER STANDARD [operator=OR, distance=2, last_as_prefix=false]")
				require.Contains(t, scan.ExplainNormalizedInfo(), "? IN test.t1.title WITH PARSER STANDARD [operator=?, distance=?, last_as_prefix=?]")
				return
			}
		}
		t.Fatal("missing full-text scan")
	})
	t.Run("group by a projected full-text score", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		const match = "fts_match_word('starter', title)"
		const query = "select " + match + " as score, count(*) from t1 where "
		tk.MustQuery("explain " + query + match + " group by score")
		tk.MustQuery("explain select score > 0 from (" + query + match + " group by score) scored")
		tk.MustContainErrMsg("explain "+query+"fts_match_word('other', title) group by score", "must match the one in WHERE")
		tk.MustContainErrMsg("explain "+query+match+" and fts_match_word('other', title) group by score", "must match the one in WHERE")
		tk.MustContainErrMsg("explain "+query+match+" group by fts_match_word('other', title)", "GROUP BY")
	})
	tk.MustExec(`create table t_multi(
		id int primary key, a text, b text collate utf8mb4_bin, c text, d text collate utf8mb4_0900_bin,
		fulltext key ft_multi(
			a with (standard),
			b with (ngram(min_gram=3)),
			c with (path_hierarchy(delimiter='/')),
			d with (exact)
		)
	)`)
	testkit.SetTiFlashReplica(t, dom, "test", "t_multi")
	t.Run("explain effective FTS defaults and residuals", func(t *testing.T) {
		const match = "fts_match_word('privateword', a, b)"
		const query = "explain format='brief' select id from t_multi where " + match
		rows := tk.MustQuery(query)
		plan := strings.Join(testdata.ConvertRowsToStrings(rows.Rows()), "\n")
		require.Contains(t, plan, "a WITH PARSER STANDARD [operator=OR, distance=0, last_as_prefix=false]")
		require.Contains(t, plan, "b WITH PARSER NGRAM [operator=AND, distance=0, last_as_prefix=false]")
		require.Contains(t, plan, "score:NoScore, topK:not pushed")
		rows = tk.MustQuery(query + " and length(c) > 37 order by fts_score() desc limit 8")
		plan = strings.Join(testdata.ConvertRowsToStrings(rows.Rows()), "\n")
		require.Contains(t, plan, "score:WithScore, topK:not pushed, residual:[")
		explain := tk.Session().GetSessionVars().StmtCtx.GetPlan().(*core.Explain)
		for _, op := range core.FlattenPhysicalPlan(explain.TargetPlan, false).Main {
			if scan, ok := op.Origin.(*physicalop.PhysicalTableScan); ok {
				normal := scan.ExplainNormalizedInfo()
				require.NotContains(t, normal, "privateword")
				require.NotContains(t, normal, "37")
				require.Contains(t, normal, "WITH PARSER NGRAM [operator=?, distance=?, last_as_prefix=?]")
				return
			}
		}
		t.Fatal("missing full-text scan")
	})
	t.Run("explain word bindings on the same column", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec(`create table ft_dual(
			id int primary key, body text, title text,
			fulltext index ft(body with (standard, ngram(min_gram=2,max_gram=2)), title with (standard))
		)`)
		testkit.SetTiFlashReplica(t, dom, "test", "ft_dual")
		const query = "select id from ft_dual where "
		const standard = "test.ft_dual.body WITH PARSER STANDARD [operator=OR, distance=0, last_as_prefix=false]"
		const ngram = "test.ft_dual.body WITH PARSER NGRAM [operator=AND, distance=0, last_as_prefix=false]"
		const first = "fts_match_word('alpha', body with parser standard)"
		const second = "fts_match_word('beta', body with parser ngram)"
		// Only the last binding changes. A list of distinct defaults loses this distinction.
		for _, tc := range []struct{ parser, binding string }{
			{"STANDARD", standard},
			{"NGRAM", ngram},
		} {
			sql := query + first + " or " + second + " or fts_match_word('ora', body with parser " + tc.parser + ")"
			scans := explainFTSScans(t, tk, sql)
			require.Len(t, scans, 1)
			plan := scans[0].ExplainInfo()
			require.Contains(t, plan, "((alpha IN "+standard+" OR beta IN "+ngram+") OR ora IN "+tc.binding+")")
			require.NotContains(t, plan, "wordDefaults:")
			const masked = " [operator=?, distance=?, last_as_prefix=?]"
			const field = "? IN test.ft_dual.body WITH PARSER "
			want := "((" + field + "STANDARD" + masked + " OR " + field + "NGRAM" + masked + ") OR " + field + tc.parser + masked + ")"
			require.Contains(t, scans[0].ExplainNormalizedInfo(), want)

			vars := tk.Session().GetSessionVars()
			previous := vars.EnableRedactLog
			vars.EnableRedactLog = "ON"
			redacted := scans[0].ExplainInfo()
			vars.EnableRedactLog = previous
			require.Contains(t, redacted, want)
		}
		// An unused parser on the index does not make a binding ambiguous.
		scans := explainFTSScans(t, tk, query+first+" and not fts_match_word('beta', body with parser standard)")
		require.Len(t, scans, 1)
		require.Contains(t, scans[0].ExplainInfo(), "(alpha IN test.ft_dual.body AND NOT(beta IN test.ft_dual.body)), wordDefaults:["+standard+"]")

		// A single WORD can also bind the same column twice. Other columns stay compact.
		scans = explainFTSScans(t, tk, query+"fts_match_word('alpha', body with parser standard, body with parser ngram, title)")
		require.Len(t, scans, 1)
		require.Contains(t, scans[0].ExplainInfo(), "alpha IN "+standard+", "+ngram+", test.ft_dual.title, wordDefaults:[test.ft_dual.title WITH PARSER STANDARD")
	})
	t.Run("duplicate fields after resolving the default parser", func(t *testing.T) {
		for _, name := range []string{"FTS_MATCH_WORD", "FTS_MATCH_PHRASE"} {
			tk.MustContainErrMsg("explain select id from t_multi where "+name+"('fast recovery', a, a with parser standard)",
				name+" contains duplicate field")
		}
	})
	t.Run("phrase prefix binding and score matching", func(t *testing.T) {
		const prefix = "fts_match_phrase('fast rec', a, last_as_prefix => true)"
		const exact = "fts_match_phrase('fast rec', a)"
		const word = "fts_match_word('fast rec', a, last_as_prefix => true)"
		tk.MustQuery("explain select fts_match_phrase('fast rec', a, last_as_prefix => false) from t_multi where " + exact)
		tk.MustQuery("explain select fts_match_phrase('fast rec', a, slop => 0, last_as_prefix => true) from t_multi where " + prefix)
		for _, mismatch := range []string{exact, word} {
			tk.MustContainErrMsg("explain select "+mismatch+" from t_multi where "+prefix, "must match the one in WHERE")
			tk.MustContainErrMsg("explain select id from t_multi where "+prefix+" order by "+mismatch+" desc limit 1", "must match the one in WHERE")
		}
		tk.MustQuery("explain select fts_score() from t_multi where " + prefix + " and not " + word + " order by fts_score() desc limit 2")
		explain := tk.Session().GetSessionVars().StmtCtx.GetPlan().(*core.Explain)
		for _, op := range core.FlattenPhysicalPlan(explain.TargetPlan, false).Main {
			if scan, ok := op.Origin.(*physicalop.PhysicalTableScan); ok {
				require.Contains(t, scan.ExplainInfo(), "ftsIndex:top2 (PHRASE(fast rec IN test.t_multi.a WITH PARSER STANDARD, slop=0, last_as_prefix=true) AND NOT(")
				require.Contains(t, scan.ExplainNormalizedInfo(), "PHRASE(? IN test.t_multi.a WITH PARSER STANDARD, slop=?, last_as_prefix=?)")
				return
			}
		}
		t.Fatal("missing full-text scan")
	})
	t.Run("phrase binding and score matching", func(t *testing.T) {
		const phrase = "fts_match_phrase('fast recovery', a with parser standard, slop => 2)"
		const exact = "fts_match_phrase('fast recovery', a)"
		const word = "fts_match_word('fast recovery', a)"
		plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
			"explain format='brief' select id, "+phrase+" as score from t_multi where "+phrase+" order by score desc limit 3",
		).Rows()), " ")
		require.Contains(t, plan, "ftsIndex:top3 PHRASE(fast recovery IN test.t_multi.a WITH PARSER STANDARD, slop=2, last_as_prefix=false)")
		tk.MustQuery("explain select fts_match_phrase('fast recovery', a, slop => 0) from t_multi where " + exact)
		tk.MustQuery("select " + phrase + " from t_multi where " + phrase + " and false").Check(testkit.Rows())
		for _, mismatch := range []string{exact, word} {
			tk.MustContainErrMsg("explain select "+mismatch+" from t_multi where "+phrase, "must match the one in WHERE")
			tk.MustContainErrMsg("explain select id from t_multi where "+phrase+" order by "+mismatch+" desc limit 1", "must match the one in WHERE")
		}
		for col, parser := range map[string]string{"b": "NGRAM", "c": "PATH_HIERARCHY", "d": "EXACT"} {
			tk.MustContainErrMsg("explain select * from t_multi where fts_match_phrase('fast recovery', a, "+col+")",
				"FTS_MATCH_PHRASE does not support the "+parser+" parser")
		}
		for _, predicate := range []string{word + " and " + phrase, word + " and not " + phrase, phrase + " or " + word} {
			tk.MustContainErrMsg("explain select "+word+" from t_multi where "+predicate, "Use FTS_SCORE()")
			tk.MustContainErrMsg("explain select "+phrase+" from t_multi where "+predicate, "Use FTS_SCORE()")
		}
		tk.MustContainErrMsg("explain select * from t_multi where "+word+" or not "+phrase, "positive")
		tk.MustContainErrMsg("explain select * from t_multi where not "+phrase, "positive")
		tk.MustQuery("explain select fts_score() from t_multi where " + phrase + " and not " + word)
		tk.MustQuery("explain select fts_score() from t_multi where " + word + " and not " + phrase)
		tk.MustQuery("explain select fts_score() from t_multi where " + phrase + " or " + word + " order by fts_score() desc limit 5")
		explain := tk.Session().GetSessionVars().StmtCtx.GetPlan().(*core.Explain)
		for _, op := range core.FlattenPhysicalPlan(explain.TargetPlan, false).Main {
			if scan, ok := op.Origin.(*physicalop.PhysicalTableScan); ok {
				require.Contains(t, scan.ExplainInfo(), "ftsIndex:top5 (PHRASE(fast recovery IN test.t_multi.a WITH PARSER STANDARD, slop=2, last_as_prefix=false) OR fast recovery IN test.t_multi.a)")
				require.Contains(t, scan.ExplainNormalizedInfo(), "PHRASE(? IN test.t_multi.a WITH PARSER STANDARD, slop=?, last_as_prefix=?)")
				return
			}
		}
		t.Fatal("missing full-text scan")
	})
	t.Run("boolean matches and total score", func(t *testing.T) {
		const (
			a      = "fts_match_word('apple', a with parser standard)"
			b      = "fts_match_word('berry', b with parser ngram)"
			c      = "fts_match_word('citrus', a)"
			d      = "fts_match_word('date', b)"
			both   = a + " and " + b
			either = a + " or " + b
		)
		tk.MustContainErrMsg("explain select id, fts_score() from t_multi where "+a+" and not ("+b+" or d='tenant')", "nullable")
		abbreviate := strings.NewReplacer(
			"apple IN test.t_multi.a", "A",
			"berry IN test.t_multi.b", "B",
			"citrus IN test.t_multi.a", "C",
			"date IN test.t_multi.b", "D",
		)
		for _, tc := range []struct{ predicate, tree string }{
			{both, "(A AND B)"},
			{a + " and not " + b, "(A AND NOT(B))"},
			{a + " and (" + b + " or " + c + ")", "(A AND (B OR C))"},
			{"(" + both + ") or " + c, "((A AND B) OR C)"},
			{"(" + either + ") and (" + c + " or " + d + ")", "((A OR B) AND (C OR D))"},
			{a + " and (" + b + " or not " + c + ")", "(A AND (B OR NOT(C)))"},
			{"(" + both + ") or (" + c + " and not " + d + ")", "((A AND B) OR (C AND NOT(D)))"},
			{a + " and " + a, "(A AND A)"},
			{a + " or " + a, "(A OR A)"},
			{a + " and not (" + b + " and not " + c + ")", "(A AND NOT((B AND NOT(C))))"},
			{"d = 'tenant' and " + both, "(A AND (B AND filter(tenant IN test.t_multi.d)))"},
		} {
			t.Run(tc.predicate, func(t *testing.T) {
				plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
					"explain format='brief' select id, fts_score() as score from t_multi where "+tc.predicate+" order by score desc limit 10",
				).Rows()), "\n")
				require.Contains(t, abbreviate.Replace(plan), "ftsIndex:top10 "+tc.tree+"->_FTS_SCORE")
				require.Contains(t, plan, "score:WithScore, topK:pushed")
			})
		}
		for _, tc := range []struct {
			query    string
			pushTopK bool
		}{
			{both + " order by fts_score() desc limit 7 offset 3", true},
			{both + " and d = 'tenant' order by fts_score() desc limit 10", true},
			{both + " and d not in ('other', 'tenant') order by fts_score() desc limit 10", false},
			{both + " and id > 5 order by fts_score() desc limit 10", false},
			{both + " and length(c) > 5 order by fts_score() desc limit 10", false},
			{both + " and b like 'abcd%wxyz' order by fts_score() desc limit 10", false},
			{both + " order by fts_score() asc limit 10", false},
			{both + " order by fts_score() desc, id limit 10", false},
			{either + " order by fts_score() desc", false},
		} {
			plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
				"explain format='brief' select id from t_multi where "+tc.query,
			).Rows()), "\n")
			require.Contains(t, plan, "->_FTS_SCORE", tc.query)
			require.Equal(t, tc.pushTopK, strings.Contains(plan, "ftsIndex:top10 "), tc.query)
			explain := tk.Session().GetSessionVars().StmtCtx.GetPlan().(*core.Explain)
			require.Equal(t, 1, explain.TargetPlan.Schema().Len(), tc.query)
		}
		tk.MustContainErrMsg("explain select "+a+", "+b+" from t_multi where "+either, "must match the one in WHERE")
		tk.MustContainErrMsg("explain select id from t_multi where "+either+" order by "+a+" + "+b+" desc limit 10", "FTS_MATCH_WORD()")
		for _, predicate := range []string{both, either, a + " and not " + b} {
			tk.MustContainErrMsg("explain select "+a+" from t_multi where "+predicate, "must match the one in WHERE")
			tk.MustContainErrMsg("explain select id from t_multi where "+predicate+" order by "+a+" desc limit 1", "must match the one in WHERE")
		}
		for _, predicate := range []string{
			a + " or not " + b,
			"(" + a + " or not " + b + ") and (" + c + " or not " + d + ")",
			"not " + a + " and d = 'tenant'",
			a + " or d = 'tenant'",
		} {
			tk.MustContainErrMsg("explain select id from t_multi where "+predicate, "positive")
		}
		for _, sql := range []string{
			"select fts_score() from t_multi",
			"select id from t_multi order by fts_score() desc limit 1",
			"select fts_score() from (select id from t_multi where " + a + ") x",
			"select id from t_multi where " + a + " and fts_score() > 1",
		} {
			tk.MustContainErrMsg("explain "+sql, "FTS_SCORE()")
		}
		tk.MustContainErrMsg("explain select fts_score(1) from t_multi where "+a, "Incorrect parameter count")
		inner := "(select id, b, fts_score() as score from t_multi where " + a + ") x"
		tk.MustContainErrMsg("explain select score from "+inner+" where "+b, "different query blocks")
		tk.MustQuery("explain select score from " + inner + " where id > 1")
		tk.MustQuery("select fts_score() from t_multi where " + both + " and false").Check(testkit.Rows())
	})
	// An explicit COLLATE can override the column's bytewise equality.
	for _, predicate := range []string{
		"d = 'ABC' collate utf8mb4_general_ci",
		"d in ('ABC' collate utf8mb4_general_ci, 'DEF')",
		"d = 'ABC' collate utf8mb4_bin",
	} {
		rows := tk.MustQuery("explain format='brief' select id from t_multi where fts_match_word('foo', a) and " +
			predicate + " order by fts_match_word('foo', a) desc limit 10")
		plan := strings.Join(testdata.ConvertRowsToStrings(rows.Rows()), "\n")
		require.Contains(t, plan, "Selection", predicate)
		require.NotContains(t, plan, " IN test.t_multi.d", predicate)
		require.NotContains(t, plan, "ftsIndex:top10", predicate)
	}
	tk.MustExec("create table t2(id int primary key, title text, fulltext key (title))")
	testkit.SetTiFlashReplica(t, dom, "test", "t2")
	tk.MustExec("create table t_common(a int, b int, title text, primary key(a,b) clustered, fulltext key (title))")
	tk.MustExec("create table t_rowid(title text, fulltext key (title))")
	testkit.SetTiFlashReplica(t, dom, "test", "t_common")
	testkit.SetTiFlashReplica(t, dom, "test", "t_rowid")

	t.Run("score and TopK sent to TiFlash", func(t *testing.T) {
		const (
			match     = "fts_match_word('starter', title)"
			multi     = "fts_match_word('starter', a, b)"
			unbounded = ^uint32(0)
		)
		for _, tc := range []struct {
			sql   string
			score bool
			topK  uint32
		}{
			{"select count(*) from t1 where " + match, false, unbounded},
			{"select * from t1 where " + match, false, unbounded},
			{"select " + match + " from t1 where " + match, true, unbounded},
			{"select " + match + ", id, " + match + " from t1 where " + match, true, unbounded},
			{"select id from t1 where " + match + " order by " + match + " desc limit 1", true, 1},
			{"select " + match + " as score, count(*) from t1 where " + match + " and length(body) > 0 group by score limit 2", true, unbounded},
			{"select count(*) from (select " + match + " as score from t1 where " + match + " group by score) s", true, unbounded},
			{"select id from t1 where " + match + " and fts_match_word('second', title)", false, unbounded},
			{"select id, " + match + " as score from t1 where " + match + " limit 3", true, unbounded},
			{"select id, " + match + " as score from t1 where " + match + " order by " + match + " desc limit 3", true, 3},
			{"select fts_score(), " + match + " from t1 where " + match, true, unbounded},
			{"select fts_score() from t1 where " + match + " or fts_match_word('second', title)", true, unbounded},
			{"select id from t1 where " + match + " order by fts_score() desc", true, unbounded},
			{"select id from (select id, fts_score() as s from t1 where " + match + ") t", false, unbounded},
			{"select a from t_common where " + match + " order by " + match + " desc limit 7 offset 3", true, 10},
			{"select _tidb_rowid from t_rowid where " + match + " order by " + match + " asc limit 2", true, unbounded},
			// OFFSET + LIMIT must saturate rather than wrap to a small TopK.
			{"select id from t1 where " + match + " order by " + match + " desc limit 7 offset 4294967294", true, unbounded},
			// Ties and residual filters must be resolved before limiting the rows.
			{"select id from t1 where " + match + " order by " + match + " desc, id limit 2", true, unbounded},
			{"select id from t1 where " + match + " and length(body)>1 order by " + match + " desc limit 2", true, unbounded},
			{"select id from t_multi where " + multi + " and d in ('a','b')", false, unbounded},
			{"select fts_match_word('starter', a with parser standard, b with parser ngram) score from t_multi where " + multi + " order by score desc limit 3", true, 3},
		} {
			scans := explainFTSScans(t, tk, tc.sql)
			require.Len(t, scans, 1, tc.sql)
			checkFTSRequest(t, tk, scans[0], tc.score, tc.topK, tc.sql)
		}
	})
	t.Run("only the ranked union branch needs scores", func(t *testing.T) {
		const sql = `(select id from t1 where fts_match_word('hello', title)
			order by fts_match_word('hello', title) desc limit 2)
			union all select id from t2 where fts_match_word('world', title)`
		scans := explainFTSScans(t, tk, sql)
		require.Len(t, scans, 2)
		require.ElementsMatch(t, []string{"t1", "t2"}, []string{scans[0].Table.Name.L, scans[1].Table.Name.L})
		for _, scan := range scans {
			if scan.Table.Name.L == "t1" {
				checkFTSRequest(t, tk, scan, true, 2, sql)
			} else {
				checkFTSRequest(t, tk, scan, false, ^uint32(0), sql)
			}
		}
	})

	plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
		"explain format='brief' select id from t_multi where fts_match_word('foo',a) and b like 'abcd%wxyz' order by fts_match_word('foo',a) desc limit 10",
	).Rows()), "\n")
	require.Contains(t, plan, "Selection")
	require.Contains(t, plan, "abcd")
	require.NotContains(t, plan, "ftsIndex:top10", "lossy inverted access needs a table recheck")
	runFTSExplainCases(t, tk, "TestTiFlashFTSIndexWhere")

	tk.MustExec(`prepare fts_exact_parameter from "explain format='brief'
		select * from t_multi where fts_match_word('foo', a) and d = ?"`)
	tk.MustExec("set @fts_exact_value = 'first'")
	preparedPlan := strings.Join(testdata.ConvertRowsToStrings(
		tk.MustQuery("execute fts_exact_parameter using @fts_exact_value").Rows(),
	), "\n")
	require.Contains(t, preparedPlan, "first IN test.t_multi.d")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec("set @fts_exact_value = 'second'")
	preparedPlan = strings.Join(testdata.ConvertRowsToStrings(
		tk.MustQuery("execute fts_exact_parameter using @fts_exact_value").Rows(),
	), "\n")
	require.Contains(t, preparedPlan, "second IN test.t_multi.d")
	require.NotContains(t, preparedPlan, "first IN test.t_multi.d")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec("deallocate prepare fts_exact_parameter")

	tk.MustExec(`prepare fts_score_explain_parameter from "explain format='brief'
		select id, d, fts_match_word('foo', a) as score from t_multi
		where fts_match_word('foo', a) and d = ?
		order by score desc limit 10"`)
	for _, value := range []string{"first", "second"} {
		tk.MustExec("set @fts_score_value = '" + value + "'")
		preparedPlan = strings.Join(testdata.ConvertRowsToStrings(
			tk.MustQuery("execute fts_score_explain_parameter using @fts_score_value").Rows(),
		), "\n")
		require.Contains(t, preparedPlan, "ftsIndex:top10 ")
		require.Contains(t, preparedPlan, value+" IN test.t_multi.d")
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	}
	tk.MustExec("deallocate prepare fts_score_explain_parameter")

	tk.MustExec(`prepare fts_path_parameter from "explain format='brief'
		select * from t_multi where fts_match_word('foo', a) and c like ?"`)
	tk.MustExec("set @fts_path_value = '/first/path/%'")
	preparedPlan = strings.Join(testdata.ConvertRowsToStrings(
		tk.MustQuery("execute fts_path_parameter using @fts_path_value").Rows(),
	), "\n")
	require.Contains(t, preparedPlan, "/first/path/ IN test.t_multi.c")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec("set @fts_path_value = '/second/path/%'")
	preparedPlan = strings.Join(testdata.ConvertRowsToStrings(
		tk.MustQuery("execute fts_path_parameter using @fts_path_value").Rows(),
	), "\n")
	require.Contains(t, preparedPlan, "/second/path/ IN test.t_multi.c")
	require.NotContains(t, preparedPlan, "/first/path/ IN test.t_multi.c")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec("deallocate prepare fts_path_parameter")

	// The same parameter can switch between exact access, a lossy prefilter
	// and a residual-only predicate. Only exact access permits index TopK.
	tk.MustExec(`prepare fts_path_score_parameter from "explain format='brief'
		select id, fts_match_word('foo', a) score from t_multi
		where fts_match_word('foo', a) and c like ? order by score desc limit 4"`)
	for _, tc := range []struct {
		pattern, prefix string
		exact           bool
	}{
		{"/first/path/%", "/first/path/", true},
		{"/second/pre%", "/second/", false},
		{"%leaf", "", false},
		{"/third/path/%", "/third/path/", true},
	} {
		tk.MustExec("set @fts_path_value = '" + tc.pattern + "'")
		rows := tk.MustQuery("execute fts_path_score_parameter using @fts_path_value")
		plan := strings.Join(testdata.ConvertRowsToStrings(rows.Rows()), "\n")
		if tc.prefix == "" {
			require.NotContains(t, plan, " IN test.t_multi.c")
		} else {
			require.Equal(t, 1, strings.Count(plan, " IN test.t_multi.c"), plan)
			require.Contains(t, plan, tc.prefix+" IN test.t_multi.c")
		}
		require.Equal(t, tc.exact, strings.Contains(plan, "ftsIndex:top4 "), plan)
		require.Equal(t, !tc.exact, strings.Contains(plan, "Selection"), plan)
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	}
	tk.MustExec("deallocate prepare fts_path_score_parameter")

	for _, testCase := range []struct {
		sql         string
		errContains string
	}{
		{"select * from t1 where fts_match_word('hello', title) or id=1", "does not cover column"},
		{"select * from t1 where not fts_match_word('hello', title)", "must require a positive full-text match"},
		{"select * from t1 where fts_match_word('hello', title)=1", "matching current TiFlash full-text index path"},
		{"select * from t1 where fts_match_word('hello', title) and fts_match_word('world', body)", "does not cover column"},
		{"select count(*) from t1 group by fts_match_word('hello', title)", "GROUP BY"},
		{"select sum(fts_match_word('hello', title)) from t1", "aggregate function arguments"},
		{"select sum(fts_match_word('hello', title)) over () from t1", "requires a matching 'FTS_MATCH_WORD()' in WHERE"},
	} {
		tk.MustContainErrMsg("explain "+testCase.sql, testCase.errContains)
	}

	tk.MustContainErrMsg("explain select * from t1 force index(primary) where fts_match_word('hello', title)", "matching current TiFlash full-text index path")
	tk.MustContainErrMsg("explain select * from t1 ignore index(title) where fts_match_word('hello', title)", "matching current TiFlash full-text index path")
	tk.MustContainErrMsg("explain select /*+ read_from_storage(tikv[t1]) */ * from t1 where fts_match_word('hello', title)", "TiKV-only storage preference")

	tk.MustExec("set @@tidb_isolation_read_engines='tikv'")
	tk.MustContainErrMsg("explain select * from t1 where fts_match_word('hello', title)", "requires TiFlash in tidb_isolation_read_engines")
	tk.MustExec("set @@tidb_isolation_read_engines='tikv,tiflash'")
	tk.MustExec("create table t_no_replica(id int primary key, title text, fulltext key (title))")
	tk.MustContainErrMsg("explain select * from t_no_replica where fts_match_word('hello', title)", "requires an available TiFlash replica")

	tk.MustExec("set @@tidb_enable_prepared_plan_cache=1")
	tk.MustExec("prepare fts_stmt from \"select * from t2 where fts_match_word('hello', title)\"")
	tk.MustQuery("execute fts_stmt")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustQuery("execute fts_stmt")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec("deallocate prepare fts_stmt")

	tk.MustExec("begin")
	tk.MustExec("insert into t1 values (2, 'dirty title', 'dirty body')")
	tk.MustContainErrMsg("explain select * from t1 where fts_match_word('hello', title)", "uncommitted changes")
	tk.MustExec("rollback")
}

func explainFTSScans(t *testing.T, tk *testkit.TestKit, sql string) []*physicalop.PhysicalTableScan {
	t.Helper()
	tk.MustQuery("explain " + sql)
	explain, ok := tk.Session().GetSessionVars().StmtCtx.GetPlan().(*core.Explain)
	require.True(t, ok, sql)
	var scans []*physicalop.PhysicalTableScan
	for _, op := range core.FlattenPhysicalPlan(explain.TargetPlan, false).Main {
		if scan, ok := op.Origin.(*physicalop.PhysicalTableScan); ok {
			scans = append(scans, scan)
		}
	}
	return scans
}

func checkFTSRequest(t *testing.T, tk *testkit.TestKit, scan *physicalop.PhysicalTableScan, score bool, topK uint32, sql string) {
	t.Helper()
	require.True(t, scan.HasFullTextIndexPushDown(), sql)
	pb, err := scan.ToPB(tk.Session().GetBuildPBCtx(), scan.StoreType)
	require.NoError(t, err, sql)
	require.NotNil(t, pb.TblScan, sql)
	require.Len(t, pb.TblScan.UsedColumnarIndexes, 1, sql)
	query := pb.TblScan.UsedColumnarIndexes[0].GetFtsQueryInfo()
	require.NotNil(t, query, sql)
	require.Equal(t, topK, query.GetTopK(), sql)
	want := tipb.FTSQueryType_FTSQueryTypeNoScore
	if score {
		want = tipb.FTSQueryType_FTSQueryTypeWithScore
	}
	require.Equal(t, want, query.QueryType, sql)
	// Even repeated projections must read a single trailing score column.
	cols := pb.TblScan.Columns
	require.NotEmpty(t, cols, sql)
	for i, col := range cols {
		require.Equal(t, score && i == len(cols)-1, col.ColumnId == model.VirtualColFTSScoreID, sql)
	}
}

func TestTiFlashFTSPathUsesPrimaryIndexForCommonHandleRange(t *testing.T) {
	setupStarterFTSTest(t)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(1)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess"))
	}()

	store := testkit.CreateMockStoreWithSchemaLease(t, 1*time.Second, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	defer func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	}()

	tk.MustExec("use test")
	tk.MustExec(`create table file_nodes(
		fs_id bigint not null,
		node_id bigint not null,
		path text not null,
		primary key(fs_id, node_id) clustered,
		fulltext key idx_path_fts(
			fs_id with (exact),
			path with (ngram(min_gram=2, max_gram=4, granularity='char'), exact)
		)
	) default charset=utf8mb4 collate=utf8mb4_bin`)
	testkit.SetTiFlashReplica(t, domain.GetDomain(tk.Session()), "test", "file_nodes")

	runFTSExplainCases(t, tk, "TestTiFlashFTSPathUsesPrimaryIndexForCommonHandleRange")
}

func TestTiFlashFTSLikePrefilterExplain(t *testing.T) {
	setupStarterFTSTest(t)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(1)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess"))
	}()

	store := testkit.CreateMockStoreWithSchemaLease(t, 1*time.Second, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	defer func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	}()

	tk.MustExec("use test")
	tk.MustExec(`create table t(
		id int primary key,
		anchor text,
		char_ngram text collate utf8mb4_bin,
		word_ci text,
		path text,
		fulltext key ft(
			anchor with (standard),
			char_ngram with (ngram(min_gram=3, granularity='char')),
			word_ci with (ngram(min_gram=3, granularity='word', lower_case=true)),
			path with (path_hierarchy(delimiter='/'))
		)
	)`)
	testkit.SetTiFlashReplica(t, domain.GetDomain(tk.Session()), "test", "t")

	runFTSExplainCases(t, tk, "TestTiFlashFTSLikePrefilterExplain")

	// The score belongs to the explicit match even when LIKE generates an identical lookup.
	const match = "fts_match_word('abcd', char_ngram with parser ngram)"
	for _, literal := range []string{"abcd", "wxyz"} {
		rows := tk.MustQuery("explain format='brief' select " + match + " from t where " + match + " and char_ngram like '%" + literal + "%'")
		plan := strings.Join(testdata.ConvertRowsToStrings(rows.Rows()), "\n")
		require.Contains(t, plan, "abcd IN test.t.char_ngram AND filter("+literal+" IN test.t.char_ngram)")
	}

	const query = "explain select id from t where fts_match_word('foo', anchor) and "
	const mismatch = "'FTS_MATCH_WORD()' in ORDER BY must match the one in WHERE"
	tk.MustContainErrMsg(query+"char_ngram like '%abcd%' order by fts_match_word('abcd', char_ngram) desc limit 10", mismatch)
	tk.MustContainErrMsg(query+"path like '/path/to/prefix%' order by fts_match_word('/path/to/', path) desc limit 10", mismatch)
}

func TestTiFlashFTSOrderByWithMultipleCoveredConditions(t *testing.T) {
	setupStarterFTSTest(t)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(1)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess"))
	}()

	store := testkit.CreateMockStoreWithSchemaLease(t, 1*time.Second, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	defer func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	}()

	tk.MustExec("use test")
	tk.MustExec(`create table t(
		id int primary key,
		anchor text,
		filter_a text collate utf8mb4_0900_bin,
		filter_b text collate utf8mb4_0900_bin,
		filter_c text collate utf8mb4_0900_bin,
		fulltext key ft(
			anchor with (standard),
			filter_a with (exact),
			filter_b with (exact),
			filter_c with (exact)
		)
	)`)
	testkit.SetTiFlashReplica(t, domain.GetDomain(tk.Session()), "test", "t")

	runFTSExplainCases(t, tk, "TestTiFlashFTSOrderByWithMultipleCoveredConditions")
}

func TestTiFlashFTSIndexTopN(t *testing.T) {
	setupStarterFTSTest(t)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(1)`))
	defer func() {
		err := failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess")
		require.NoError(t, err)
	}()

	store := testkit.CreateMockStoreWithSchemaLease(t, 1*time.Second, mockstore.WithMockTiFlash(2))

	tk := testkit.NewTestKit(t, store)

	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	defer func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	}()

	tk.MustExec("use test")
	tk.MustExec("create table t1(id INT, title TEXT, body TEXT, FULLTEXT KEY (title))")
	tk.MustExec("insert into t1 values (1, 'this is title', 'this is body')")
	dom := domain.GetDomain(tk.Session())
	testkit.SetTiFlashReplica(t, dom, "test", "t1")

	runFTSExplainCases(t, tk, "TestTiFlashFTSIndexTopN")
}

func TestTiFlashFTSIndexJoin(t *testing.T) {
	setupStarterFTSTest(t)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(1)`))
	defer func() {
		err := failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess")
		require.NoError(t, err)
	}()

	store := testkit.CreateMockStoreWithSchemaLease(t, 1*time.Second, mockstore.WithMockTiFlash(2))

	tk := testkit.NewTestKit(t, store)

	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	defer func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	}()

	tk.MustExec("use test")
	tk.MustExec("create table file_chunks(chunk_id INT, file_id INT, body TEXT, FULLTEXT KEY (body))")
	tk.MustExec("create table files(file_id INT, path TEXT)")
	dom := domain.GetDomain(tk.Session())
	testkit.SetTiFlashReplica(t, dom, "test", "file_chunks")

	runFTSExplainCases(t, tk, "TestTiFlashFTSIndexJoin")

	const match = "fts_match_word('hello', c.body)"
	const query = "explain format='brief' select f.path, c.body from files f join file_chunks c on f.file_id = c.file_id where " + match
	for _, sql := range []string{
		query + " order by " + match + " desc limit 10",
		query + " and length(c.body) > 3 order by " + match + " desc, c.chunk_id limit 3 offset 2",
	} {
		plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows()), "\n")
		require.Contains(t, plan, "->_FTS_SCORE")
		require.NotContains(t, plan, "ftsIndex:top")
		explain := tk.Session().GetSessionVars().StmtCtx.GetPlan().(*core.Explain)
		require.Equal(t, 2, explain.TargetPlan.Schema().Len())
	}
	tk.MustContainErrMsg(query+" order by fts_match_word('other', c.body) limit 1", "must match the one in WHERE")

	// A self-join shares table column IDs, but each alias has its own score.
	const selfJoin = "explain select c.chunk_id from file_chunks c join file_chunks d on c.file_id = d.file_id where " + match
	const other = "fts_match_word('hello', d.body)"
	tk.MustContainErrMsg(selfJoin+" order by "+other+" desc limit 1", "FTS_MATCH_WORD()")
	tk.MustQuery(selfJoin + " and fts_match_word('world', d.body) order by " + match + " desc limit 1")
}

// TestTiFlashFTSPredicateContracts checks that index coverage changes execution,
// without hiding logical predicates from range, statistics, or FD reasoning.
func TestTiFlashFTSPredicateContracts(t *testing.T) {
	setupStarterFTSTest(t)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(1)`))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess"))
	})
	store := testkit.CreateMockStoreWithSchemaLease(t, time.Second, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	t.Cleanup(func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	})
	tk.MustExec("use test")
	tk.MustExec(`create table t_int(id bigint primary key clustered, body text, tag bigint,
		fulltext key ft_text(body with (standard)),
		fulltext key ft_cover(body with (standard), id with (exact), tag with (exact)))`)
	tk.MustExec(`create table t_common(k1 bigint not null, k2 bigint not null, body text, tag bigint,
		primary key(k1,k2) clustered,
		fulltext key ft_text(body with (standard)),
		fulltext key ft_cover(body with (standard), k1 with (exact), k2 with (exact), tag with (exact)))`)
	dom := domain.GetDomain(tk.Session())
	testkit.SetTiFlashReplica(t, dom, "test", "t_int")
	testkit.SetTiFlashReplica(t, dom, "test", "t_common")
	for _, tc := range []struct{ table, predicate, expectedRange string }{
		{"t_int", "id=42", "range:[42,42]"},
		{"t_common", "k1=42 and k2=7", "range:[42 7,42 7]"},
	} {
		t.Run(tc.table+" range", func(t *testing.T) {
			for _, index := range []string{"ft_text", "ft_cover"} {
				plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
					"explain format='brief' select body from "+tc.table+" force index("+index+") where fts_match_word('foo',body) and "+tc.predicate,
				).Rows()), "\n")
				require.Contains(t, plan, "TableRangeScan", index)
				require.Contains(t, plan, tc.expectedRange, index)
			}
		})
		t.Run(tc.table+" estimates", func(t *testing.T) {
			var expected any
			for _, index := range []string{"ft_text", "ft_cover"} {
				rows := tk.MustQuery("explain format='brief' select body from " + tc.table + " force index(" + index + ") where fts_match_word('foo',body) and tag=7").Rows()
				if expected == nil {
					expected = rows[0][1]
				} else {
					require.Equal(t, expected, rows[0][1])
					require.NotContains(t, strings.Join(testdata.ConvertRowsToStrings(rows), "\n"), "Selection")
				}
			}
		})
	}

	t.Run("covered predicates still request column statistics", func(t *testing.T) {
		ctx := context.Background()
		stmts, err := tk.Session().Parse(ctx, "select body from t_int force index(ft_cover) where fts_match_word('foo',body) and tag=7")
		require.NoError(t, err)
		node := resolve.NewNodeW(stmts[0])
		require.NoError(t, core.Preprocess(ctx, tk.Session(), node,
			core.WithPreprocessorReturn(&core.PreprocessorReturn{InfoSchema: dom.InfoSchema()})))
		plan, err := core.BuildLogicalPlanForTest(ctx, tk.Session(), node, dom.InfoSchema())
		require.NoError(t, err)
		logical, _, err := (&core.PPDSolver{}).Optimize(ctx, plan.(base.LogicalPlan))
		require.NoError(t, err)
		columns, _, _, _, _ := rule.CollectColumnStatsUsage(logical)
		// Both body and tag remain predicate columns even though FTS evaluates them.
		require.Len(t, columns, 2)
		for column, fullLoad := range columns {
			require.Contains(t, []int64{2, 3}, column.ID)
			require.True(t, fullLoad)
		}
		_, _, err = core.RecursiveDeriveStats4Test(logical)
		require.NoError(t, err)
		var checkAccessCounts func(base.LogicalPlan)
		checked := false
		checkAccessCounts = func(plan base.LogicalPlan) {
			if ds, ok := plan.(*logicalop.DataSource); ok {
				require.Len(t, ds.PossibleAccessPaths, 1)
				path := ds.PossibleAccessPaths[0]
				require.Empty(t, path.IndexFilters)
				require.Equal(t, path.CountAfterAccess, path.CountAfterIndex, "a fused inverted query is one access stage")
				require.Equal(t, ds.StatsInfo().RowCount, path.CountAfterAccess, "all predicates are covered by access")
				checked = true
			}
			for _, child := range plan.Children() {
				checkAccessCounts(child)
			}
		}
		checkAccessCounts(logical)
		require.True(t, checked)
	})
	tk.MustExec("create table t_outer(id bigint primary key)")
	t.Run("non-null FD permits anti semi join", func(t *testing.T) {
		for _, index := range []string{"ft_text", "ft_cover"} {
			plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
				"explain format='brief' select l.id from t_outer l left join (select id,tag from t_int force index("+index+") where fts_match_word('foo',body) and tag=7) r on l.id=r.id where r.tag is null",
			).Rows()), "\n")
			require.Contains(t, plan, "anti semi join", index)
			require.NotContains(t, plan, "left outer join", index)
		}
	})
	t.Run("correlated alternatives retain inverted access", func(t *testing.T) {
		for _, mode := range []string{"OFF", "ON"} {
			tk.MustExec("set tidb_opt_enable_alternative_logical_plans=" + mode)
			plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
				"explain format='brief' select id from t_outer where id<10 and id in (select tag from t_int force index(ft_cover) where fts_match_word('foo',body) and id=42)",
			).Rows()), "\n")
			require.Contains(t, plan, "ftsIndex:")
			require.Contains(t, plan, "42 IN test.t_int.id")
		}
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans=OFF")
	})
	t.Run("TopK waits for handle range classification", func(t *testing.T) {
		for _, tc := range []struct {
			table, index, predicate string
			bounded                 bool
		}{
			{"t_int", "ft_text", "id=42", false},
			{"t_int", "ft_cover", "id=42", true},
			{"t_int", "ft_cover", "id>42", false},
			{"t_common", "ft_text", "k1=42 and k2=7", false},
			{"t_common", "ft_cover", "k1=42 and k2=7", true},
		} {
			plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
				"explain format='brief' select body from "+tc.table+" force index("+tc.index+") where fts_match_word('foo',body) and "+tc.predicate+" order by fts_match_word('foo',body) desc limit 10",
			).Rows()), "\n")
			require.Contains(t, plan, "TableRangeScan")
			require.NotContains(t, plan, "Selection")
			require.Equal(t, tc.bounded, strings.Contains(plan, "ftsIndex:top10"), plan)
		}
	})
	t.Run("TopK depends on residual execution", func(t *testing.T) {
		for _, predicate := range []string{"tag=7", "tag=7 and tag>1", "tag>7"} {
			plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(
				"explain format='brief' select id,fts_match_word('foo',body) score from t_int force index(ft_cover) where fts_match_word('foo',body) and "+predicate+" order by score desc limit 10",
			).Rows()), "\n")
			if strings.HasPrefix(predicate, "tag=7") {
				require.Contains(t, plan, "ftsIndex:top10")
				require.NotContains(t, plan, "Selection")
			} else {
				require.NotContains(t, plan, "ftsIndex:top10")
				require.Contains(t, plan, "Selection")
			}
		}
	})
}

func setupStarterFTSTest(t *testing.T) {
	t.Helper()
	if !kerneltype.IsNextGen() {
		t.Skip("starter deploy mode is nextgen-only")
	}
	previous := deploymode.Get()
	require.NoError(t, deploymode.Set(deploymode.Starter))
	t.Cleanup(func() { require.NoError(t, deploymode.Set(previous)) })
}
