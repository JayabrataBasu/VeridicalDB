package exec

import (
	"fmt"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
)

// literalSQL returns a value as SQL.
func literalSQL(v catalog.Value) string {
	if v.IsNull {
		return "NULL"
	}
	quoted := "'" + strings.ReplaceAll(v.String(), "'", "''") + "'"
	switch v.Type {
	case catalog.TypeInt32, catalog.TypeInt64:
		return v.String()
	case catalog.TypeBool:
		return strings.ToUpper(v.String())
	case catalog.TypeFloat64:
		text := v.String()
		if !strings.ContainsAny(text, ".e") {
			text += ".0" // or it would read back as an integer
		}
		return text
	case catalog.TypeDecimal:
		if strings.Contains(v.Text, ".") {
			return v.Text
		}
		return fmt.Sprintf("CAST(%s AS %s)", quoted, v.Type)
	case catalog.TypeUUID, catalog.TypeBytes, catalog.TypeDate, catalog.TypeTimestamp, catalog.TypeTimestampTZ, catalog.TypeJSON:
		return fmt.Sprintf("CAST(%s AS %s)", quoted, v.Type)
	}
	return quoted
}

func columnSQL(name string) string {
	table, column, ok := strings.Cut(name, ".")
	if !ok {
		return token.QuoteName(name)
	}
	return token.QuoteName(table) + "." + token.QuoteName(column)
}

func listSQL(list []ast.Expression) string {
	parts := make([]string, len(list))
	for i, x := range list {
		parts[i] = exprToString(x)
	}
	return strings.Join(parts, ", ")
}

// exprToString converts an expression to SQL. It is used to store CHECK
// constraints and defaults. Parts that cannot be stored become a "?", which does
// not parse; see storable.
func exprToString(expr ast.Expression) string {
	not := func(b bool) string {
		if b {
			return "NOT "
		}
		return ""
	}
	switch e := expr.(type) {
	case nil:
		return ""
	case *ast.LiteralExpr:
		return literalSQL(e.Value)

	case *ast.ColumnRef:
		return columnSQL(e.Name)

	case *ast.BinaryExpr:
		return fmt.Sprintf("(%s %s %s)", exprToString(e.Left), tokenToOperator(e.Op), exprToString(e.Right))

	case *ast.UnaryExpr:
		if e.Op == token.TOKEN_NOT {
			return fmt.Sprintf("NOT (%s)", exprToString(e.Expr))
		}
		return fmt.Sprintf("-(%s)", exprToString(e.Expr))

	case *ast.InExpr:
		if e.Subquery != nil || e.Array != nil {
			return "?"
		}
		return fmt.Sprintf("(%s %sIN (%s))", exprToString(e.Left), not(e.Not), listSQL(e.Values))

	case *ast.BetweenExpr:
		return fmt.Sprintf("(%s %sBETWEEN %s AND %s)", exprToString(e.Expr), not(e.Not), exprToString(e.Low), exprToString(e.High))

	case *ast.LikeExpr:
		op := "LIKE"
		if e.CaseInsensitive {
			op = "ILIKE"
		}
		return fmt.Sprintf("(%s %s%s %s)", exprToString(e.Expr), not(e.Not), op, exprToString(e.Pattern))

	case *ast.FunctionExpr:
		if strings.EqualFold(e.Name, "EXTRACT") && len(e.Args) == 2 {
			return fmt.Sprintf("DATE_PART(%s)", listSQL(e.Args))
		}
		if e.Name == "ARRAY" {
			return "ARRAY[" + listSQL(e.Args) + "]"
		}
		switch e.Name {
		case "CURRENT_TIMESTAMP", "CURRENT_DATE", "LOCALTIMESTAMP", "CURRENT_USER", "SESSION_USER", "CURRENT_CATALOG", "CURRENT_SCHEMA":
			if len(e.Args) == 0 {
				return e.Name
			}
		}
		return fmt.Sprintf("%s(%s)", e.Name, listSQL(e.Args))

	case *ast.CaseExpr:
		var sb strings.Builder
		sb.WriteString("CASE")
		if e.Operand != nil {
			sb.WriteString(" " + exprToString(e.Operand))
		}
		for _, when := range e.Whens {
			fmt.Fprintf(&sb, " WHEN %s THEN %s", exprToString(when.Condition), exprToString(when.Result))
		}
		if e.Else != nil {
			sb.WriteString(" ELSE " + exprToString(e.Else))
		}
		return sb.String() + " END"

	case *ast.IsNullExpr:
		return fmt.Sprintf("(%s IS %sNULL)", exprToString(e.Expr), not(e.Not))

	case *ast.CastExpr:
		if e.Elem != catalog.TypeUnknown {
			return fmt.Sprintf("CAST(%s AS %s[])", exprToString(e.Expr), e.Elem)
		}
		return fmt.Sprintf("CAST(%s AS %s)", exprToString(e.Expr), catalog.TypeSQL(e.TargetType, e.Length))
	}
	return "?"
}

var operators = map[token.TokenType]string{
	token.TOKEN_EQ:      "=",
	token.TOKEN_NE:      "<>",
	token.TOKEN_LT:      "<",
	token.TOKEN_LE:      "<=",
	token.TOKEN_GT:      ">",
	token.TOKEN_GE:      ">=",
	token.TOKEN_AND:     "AND",
	token.TOKEN_OR:      "OR",
	token.TOKEN_PLUS:    "+",
	token.TOKEN_MINUS:   "-",
	token.TOKEN_STAR:    "*",
	token.TOKEN_SLASH:   "/",
	token.TOKEN_PERCENT: "%",
	token.TOKEN_CONCAT:  "||",

	token.TOKEN_BIT_AND:     "&",
	token.TOKEN_BIT_OR:      "|",
	token.TOKEN_SHIFT_LEFT:  "<<",
	token.TOKEN_SHIFT_RIGHT: ">>",

	token.TOKEN_REGEX:        "~",
	token.TOKEN_REGEX_CI:     "~*",
	token.TOKEN_NOT_REGEX:    "!~",
	token.TOKEN_NOT_REGEX_CI: "!~*",
}

// tokenToOperator converts a token type to its SQL string representation.
func tokenToOperator(op token.TokenType) string {
	if s, ok := operators[op]; ok {
		return s
	}
	return "?"
}
