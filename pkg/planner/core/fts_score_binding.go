// Copyright 2026 PingCAP, Inc.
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

package core

import (
	"context"
	"slices"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
)

// ftsScoreScope lives for one buildSelect call. The scan owns one score column,
// while each visible SELECT item gets its own name and output column.
type ftsScoreScope struct {
	sel       *ast.SelectStmt
	fields    []int
	orderBy   *ast.ByItem
	orderSlot int
	column    *expression.Column
}

func isFTSMatchWord(expr ast.ExprNode) bool {
	call, ok := expr.(*ast.FuncCallExpr)
	return ok && call.Schema.L == "" && call.FnName.L == ast.FTSMatchWord
}

func withoutParentheses(expr ast.ExprNode) ast.ExprNode {
	for {
		p, ok := expr.(*ast.ParenthesesExpr)
		if !ok {
			return expr
		}
		expr = p.Expr
	}
}

// Count explicit calls before rewriting can fold away terms such as A OR FALSE.
// Subqueries have their own scope. For ORDER BY, count resolved aliases as well.
type ftsScoreVisitor struct {
	count     int
	skipAgg   bool
	colMapper map[*ast.ColumnNameExpr]int
	fields    []int
}

func (v *ftsScoreVisitor) Enter(node ast.Node) bool {
	switch n := node.(type) {
	case *ast.SubqueryExpr:
		return true
	case *ast.AggregateFuncExpr, *ast.WindowFuncExpr:
		return v.skipAgg
	case *ast.FuncCallExpr:
		if isFTSMatchWord(n) {
			v.count++
		}
	case *ast.ColumnNameExpr:
		if index, ok := v.colMapper[n]; ok && slices.Contains(v.fields, index) {
			v.count++
		}
	}
	return false
}

func (*ftsScoreVisitor) Leave(ast.Node) bool { return true }

func hasWrappedFTSMatchWord(expr ast.ExprNode) bool {
	// Aggregate and window arguments have their own diagnostics.
	switch expr.(type) {
	case *ast.ColumnNameExpr, ast.ValueExpr, *ast.PositionExpr, *ast.SubqueryExpr:
		return false
	}
	v := ftsScoreVisitor{skipAgg: true}
	ast.Walk(expr, &v)
	return v.count != 0
}

func (b *PlanBuilder) collectFTSScore(sel *ast.SelectStmt) (*ftsScoreScope, error) {
	var fields []int
	for i, field := range sel.Fields.Fields {
		if field.Auxiliary {
			continue
		}
		if isFTSMatchWord(withoutParentheses(field.Expr)) {
			fields = append(fields, i)
		} else if hasWrappedFTSMatchWord(field.Expr) {
			return nil, plannererrors.ErrWrongUsage.FastGen("'FTS_MATCH_WORD()' in SELECT must not be wrapped in expressions")
		}
	}
	var orderBy *ast.ByItem
	if sel.OrderBy != nil {
		for i, item := range sel.OrderBy.Items {
			if !isFTSMatchWord(withoutParentheses(item.Expr)) {
				if hasWrappedFTSMatchWord(item.Expr) {
					return nil, wrappedFTSOrderByError()
				}
				continue
			}
			if sel.Limit == nil {
				return nil, plannererrors.ErrWrongUsage.FastGen("Currently 'FTS_MATCH_WORD()' in ORDER BY without a LIMIT clause is not supported, try specify a very large LIMIT as a workaround")
			}
			if i != 0 {
				return nil, nonFirstFTSOrderByError()
			}
			orderBy = item
		}
	}
	if len(fields) == 0 && orderBy == nil {
		return nil, nil
	}
	if sel.Distinct || sel.Having != nil || b.detectSelectAgg(sel) || b.detectSelectWindow(sel) ||
		sel.WindowSpecs != nil || (sel.LockInfo != nil && sel.LockInfo.LockType != ast.SelectLockNone) {
		return nil, unsupportedFTSContextError("score expressions outside a simple SELECT")
	}
	var where ftsScoreVisitor
	if sel.Where != nil {
		ast.Walk(sel.Where, &where)
	}
	if where.count != 1 {
		clause := "SELECT"
		if len(fields) == 0 {
			clause = "ORDER BY"
		}
		if where.count == 0 {
			if orderBy != nil && len(fields) == 0 {
				return nil, plannererrors.ErrWrongUsage.FastGen("Unsupported 'FTS_MATCH_WORD()' usage. It must be used with a WHERE clause and must be used alone")
			}
			return nil, plannererrors.ErrWrongUsage.FastGen("'FTS_MATCH_WORD()' in " + clause + " requires a matching 'FTS_MATCH_WORD()' in WHERE")
		}
		return nil, plannererrors.ErrWrongUsage.FastGen("'FTS_MATCH_WORD()' in " + clause + " must match the one in WHERE. Only one top-level FTS_MATCH_WORD() is supported")
	}
	score := &ftsScoreScope{sel: sel, fields: fields, orderBy: orderBy}
	// Check resolved aliases even if a subquery's ORDER BY will be removed.
	if sel.OrderBy != nil {
		for i, item := range sel.OrderBy.Items {
			if item != score.orderBy {
				if err := score.checkOrderBy(b, i, item.Expr); err != nil {
					return nil, err
				}
			}
		}
	}
	return score, nil
}

// Resolve every score request on the same input as WHERE. The rewritten calls
// are used only for validation. No scalar MATCH survives in Projection or Sort.
func (s *ftsScoreScope) bind(ctx context.Context, b *PlanBuilder, p base.LogicalPlan, anchor expression.Expression) error {
	if _, dirty := p.(*logicalop.LogicalUnionScan); dirty {
		return plannererrors.ErrWrongUsage.FastGen(logicalop.FTSMatchWordDirtyTxnErrMsg)
	}
	ds, ok := p.(*logicalop.DataSource)
	if !ok || ds.SampleInfo != nil || anchor == nil {
		return invalidFTSWhereShapeError()
	}
	oldClause := b.curClause
	defer func() { b.curClause = oldClause }()
	uses := make([]logicalop.FTSScoreUse, 0, len(s.fields)+1)
	add := func(expr ast.ExprNode, clause clauseCode) error {
		b.curClause = clause
		e, np, err := b.rewrite(ctx, expr, ds, nil, true)
		if err != nil {
			return err
		}
		if np != ds {
			return invalidFTSWhereShapeError()
		}
		uses = append(uses, logicalop.FTSScoreUse{Expr: e, InOrderBy: clause == orderByClause})
		return nil
	}
	for _, i := range s.fields {
		if err := add(s.sel.Fields.Fields[i].Expr, fieldList); err != nil {
			return err
		}
	}
	if s.orderBy != nil {
		if err := add(s.orderBy.Expr, orderByClause); err != nil {
			return err
		}
		if len(s.fields) > 0 {
			s.orderSlot = s.fields[0]
		}
	}
	var err error
	s.column, err = ds.BindFTSScoreColumn(anchor, uses)
	return err
}

func wrappedFTSOrderByError() error {
	return plannererrors.ErrWrongUsage.FastGen("'FTS_MATCH_WORD()' in ORDER BY must not be wrapped in expressions")
}

func nonFirstFTSOrderByError() error {
	return plannererrors.ErrWrongUsage.FastGen("FTS_MATCH_WORD() must be used as the first item in ORDER BY")
}

// Use the normal alias resolution rules. Check the original alias use
// before expressions such as "s IS NULL" can be folded to constants.
func (s *ftsScoreScope) checkOrderBy(b *PlanBuilder, i int, expr ast.ExprNode) error {
	if pos, ok := withoutParentheses(expr).(*ast.PositionExpr); ok && pos.P == nil {
		if i != 0 && slices.Contains(s.fields, pos.N-1) {
			return nonFirstFTSOrderByError()
		}
		return nil
	}
	v := ftsScoreVisitor{colMapper: b.colMapper, fields: s.fields}
	ast.Walk(expr, &v)
	if v.count == 0 {
		return nil
	}
	if i != 0 {
		return nonFirstFTSOrderByError()
	}
	if _, ok := withoutParentheses(expr).(*ast.ColumnNameExpr); !ok {
		return wrappedFTSOrderByError()
	}
	return nil
}
