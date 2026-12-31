package byname

import (
	"fmt"
	"strconv"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
)

// Widening is how an existing column's type has to change to hold the query's values.
type Widening int

const (
	// WidenNone: the column's type already holds the query's values, or the types aren't compared (STRUCT,
	// GEOGRAPHY, unknown): the database checks the insert as it does today.
	WidenNone Widening = iota
	// WidenLossless: every value the column has keeps its exact value.
	WidenLossless
	// WidenLossy: values or their meaning can change (BIGINT to DOUBLE, a number to a string).
	WidenLossy
)

// TypeChange is an existing column whose type is widened, with both types written in the platform's dialect.
type TypeChange struct {
	Column string
	From   string
	To     string
	Lossy  bool
}

// ColumnWidener writes the ALTER statements that change existing columns' types, named as the insert names it. An
// error names a change the platform can't make. Platforms whose ColumnAdder doesn't implement it don't widen yet.
type ColumnWidener interface {
	WidenColumnsSQL(a *pipeline.Asset, changes []TypeChange) ([]string, error)
}

func (c *Cache) widener(connection string) ColumnWidener {
	w, _ := c.adder(connection).(ColumnWidener)
	return w
}

// WidenColumns returns the ALTER statements that widen the columns the last check found for the asset (none when
// there are none), or the platform's reason it can't.
func WidenColumns(c *Cache, connection string, a *pipeline.Asset) ([]string, error) {
	w := c.widener(connection)
	if w == nil {
		return nil, nil
	}
	changes := c.TypeChanges(connection, a.Name)
	if len(changes) == 0 {
		return nil, nil
	}
	return w.WidenColumnsSQL(a, changes)
}

// WidenedType returns the type a column of type table needs to also hold the query's type, and how that changes
// the column's values. Both types are read with main's type parser for the dialect. The rules are ingestr's, from
// https://github.com/bruin-data/ingestr/blob/3d7848fd24221ce3ce4856d75467ba2539c2fe42/pkg/schemaevolution/widen.go:
// the wider type along its paths, else a string, else JSON. TestWidenedTypeMatchesIngestr keeps them in step.
func WidenedType(table, query, dialect string) (string, Widening) {
	a, b := shapeOf(table, dialect), shapeOf(query, dialect)
	if a.kind == kindUnknown || b.kind == kindUnknown || a.rendered == b.rendered {
		return "", WidenNone
	}
	if a.kind == b.kind {
		if unknownBound(a, b) {
			return "", WidenNone // the insert checks the values; BigQuery never gives a query's length or precision
		}
		return widenedWithin(a, b, dialect)
	}
	if (a.kind == kindFloat && b.kind == kindDecimal) || (a.kind == kindDecimal && b.kind == kindFloat) {
		if floatTakesDecimal[dialect] {
			if a.kind == kindFloat {
				return "", WidenNone // the insert converts the decimal
			}
			return b.rendered, WidenLossy
		}
		return fallback(a, b, dialect) // neither holds the other's values exactly
	}
	if a.kind == kindDecimal && b.kind == kindInt {
		if a.sized {
			return "", WidenNone // like a query type without a precision: the insert checks the values
		}
		return widenedWithin(a, shape{kind: kindDecimal, digits: b.digits}, dialect) // the decimal needs its digits
	}
	switch {
	case canWiden(b, a):
		return "", WidenNone // the column already holds the query's values
	case canWiden(a, b):
		if a.kind == kindInt && b.kind == kindDecimal {
			return widenedWithin(shape{kind: kindDecimal, digits: a.digits}, b, dialect)
		}
		return b.rendered, lossiness(a, b)
	}
	return fallback(a, b, dialect)
}

// unknownBound: the column has a length or precision and the query's type states none, so it isn't known to be wider.
func unknownBound(a, b shape) bool {
	switch a.kind {
	case kindText, kindBinary:
		return a.length != 0 && b.length == 0
	case kindDecimal:
		return a.sized && !b.sized && (a.big || !b.big) // a BIGDECIMAL query still needs a BIGDECIMAL column
	default:
		return false
	}
}

// sameBaseType: the same type apart from a length or precision, which BigQuery checks per value, not per array.
func sameBaseType(a, b shape) bool {
	return a.kind == b.kind && a.bits == b.bits && a.big == b.big
}

// fallback is the type for two types without a path between them: a string when both widen to one, else JSON.
func fallback(a, b shape, dialect string) (string, Widening) {
	text := shape{kind: kindText}
	if canWiden(a, text) && canWiden(b, text) {
		if t := render("TEXT", dialect); t != "" {
			return t, WidenLossy
		}
	}
	if j := render("JSON", dialect); j != "" {
		return j, WidenLossy
	}
	return "", WidenNone
}

type kind int

// The kinds, as ingestr's types.
const (
	kindUnknown kind = iota
	kindBool
	kindInt
	kindFloat
	kindDecimal
	kindDate
	kindTime
	kindTimestamp // no time zone
	kindTimestampTZ
	kindBinary
	kindUUID
	kindInterval
	kindText
	kindJSON
	kindArray
)

// widensTo are ingestr's widening paths: the kinds a kind widens to, besides itself (an integer or float with more
// bits, a decimal, string or binary with more digits or length).
var widensTo = map[kind][]kind{
	kindBool:        {kindText, kindJSON},
	kindInt:         {kindFloat, kindDecimal, kindText, kindJSON},
	kindFloat:       {kindDecimal, kindText, kindJSON},
	kindDecimal:     {kindText, kindJSON},
	kindDate:        {kindTimestamp, kindTimestampTZ, kindText, kindJSON},
	kindTime:        {kindText, kindJSON},
	kindTimestamp:   {kindTimestampTZ, kindText, kindJSON},
	kindTimestampTZ: {kindText, kindJSON},
	kindBinary:      {kindText, kindJSON},
	kindUUID:        {kindText, kindJSON},
	kindInterval:    {kindText, kindJSON},
	kindText:        {kindJSON},
	kindArray:       {kindJSON},
}

// shape is a parsed type, as the widening rules compare it.
type shape struct {
	kind     kind
	rendered string
	digits   int    // integers and decimals: digits before the point
	scale    int    // decimals: digits after the point
	big      bool   // decimals: the dialect's BIGDECIMAL, which never narrows back to DECIMAL
	sized    bool   // decimals: the precision is written, not the dialect's default
	bits     int    // integers and floats
	length   int    // text and binary: 0 is unbounded
	element  string // arrays: the element type
}

// canWiden reports whether ingestr widens type x to type y. Integers widen to a float only with 64 bits.
func canWiden(x, y shape) bool {
	if x.kind == y.kind {
		return true
	}
	if x.kind == kindInt && y.kind == kindFloat && y.bits < 64 {
		return false
	}
	for _, k := range widensTo[x.kind] {
		if k == y.kind {
			return true
		}
	}
	return false
}

// lossiness says whether widening x to y can change a value or its meaning: to a string or JSON, a 64-bit integer
// to a float, a float to a decimal, or a timestamp to one read in a time zone.
func lossiness(x, y shape) Widening {
	switch {
	case y.kind == kindText || y.kind == kindJSON,
		x.kind == kindInt && y.kind == kindFloat && x.bits > 32,
		x.kind == kindFloat && y.kind == kindDecimal,
		x.kind == kindTimestamp && y.kind == kindTimestampTZ:
		return WidenLossy
	}
	return WidenLossless
}

// widenedWithin widens within one kind: more bits, digits or length, never fewer.
func widenedWithin(a, b shape, dialect string) (string, Widening) {
	switch a.kind {
	case kindInt, kindFloat:
		if b.bits > a.bits {
			return b.rendered, WidenLossless
		}
	case kindDecimal:
		if b.digits <= a.digits && b.scale <= a.scale {
			return "", WidenNone
		}
		digits, scale := max(a.digits, b.digits), max(a.scale, b.scale)
		return renderDecimal(digits+scale, scale, a.big, dialect), WidenLossless
	case kindText, kindBinary:
		if a.length != 0 && (b.length == 0 || b.length > a.length) {
			return b.rendered, WidenLossless
		}
	case kindArray:
		elem, w := WidenedType(a.element, b.element, dialect)
		// BigQuery inserts an array only with the same element type, so the column's must become the query's
		if ea, eb := shapeOf(a.element, dialect), shapeOf(b.element, dialect); exactArrays[dialect] && !sameBaseType(ea, eb) &&
			(elem == "" || !sameBaseType(shapeOf(elem, dialect), eb)) {
			elem, w = fallback(ea, eb, dialect)
		}
		if elem == "" {
			return "", WidenNone
		}
		if out := render("ARRAY<"+elem+">", dialect); out != "" {
			return out, w
		}
	default:
	}
	return "", WidenNone
}

var intBits = map[sqlengine.DType]int{
	sqlengine.DT_TINYINT: 8, sqlengine.DT_SMALLINT: 16, sqlengine.DT_MEDIUMINT: 32, sqlengine.DT_INT: 32, sqlengine.DT_BIGINT: 64,
}

// intDigits are the digits an integer of so many bits has.
var intDigits = map[int]int{8: 3, 16: 5, 32: 10, 64: 19}

// floatTakesDecimal are the dialects whose float column takes a decimal as is and whose decimal column can become a
// float (BigQuery's assignment and ALTER COLUMN rules), where ingestr's rules use a string.
var floatTakesDecimal = map[string]bool{"bigquery": true}

// ConvertHint is the query expression that gives the column the table's type: a CAST, or on a dialect that can't
// CAST between array element types, the array rebuilt in order from its CAST elements.
func ConvertHint(column, typ, dialect string) string {
	quote := func(name string) (string, error) { return QuoteColumn(name, dialect) }
	if exactArrays[dialect] { // BigQuery: quoted only when it must be, as names aren't case sensitive
		quote = func(name string) (string, error) { return sqlengine.ToIdentifier(name, nil).SQL(dialect, nil) }
	}
	if q, err := quote(column); err == nil {
		column = q
	}
	if s := shapeOf(typ, dialect); exactArrays[dialect] && s.kind == kindArray {
		return fmt.Sprintf("ARRAY(SELECT CAST(x AS %s) FROM UNNEST(%s) AS x WITH OFFSET AS o ORDER BY o) AS %s", s.element, column, column)
	}
	return fmt.Sprintf("CAST(%s AS %s) AS %s", column, typ, column)
}

// exactArrays are the dialects that insert an array only into one of the same element type.
var exactArrays = map[string]bool{"bigquery": true}

// decimalLimits are the most integer digits and scale of the dialect's DECIMAL; more is a BIGDECIMAL.
var decimalLimits = map[string][2]int{
	"bigquery": {29, 9},
}

// renderDecimal writes a decimal of that precision and scale, bare when it's the dialect's default; big keeps a
// BIGDECIMAL one.
func renderDecimal(precision, scale int, big bool, dialect string) string {
	name := sqlengine.DT_DECIMAL
	if limit, ok := decimalLimits[dialect]; big || ok && (precision-scale > limit[0] || scale > limit[1]) {
		name = sqlengine.DT_BIGDECIMAL
	}
	names := map[sqlengine.DType]string{sqlengine.DT_DECIMAL: "DECIMAL", sqlengine.DT_BIGDECIMAL: "BIGDECIMAL"}
	if def, known := decimalDefaults[dialect][name]; known && def == [2]int{precision, scale} {
		return render(names[name], dialect)
	}
	return render(fmt.Sprintf("%s(%d, %d)", names[name], precision, scale), dialect)
}

// decimalDefaults are the precision and scale of a decimal type written without them, where main doesn't say.
var decimalDefaults = map[string]map[sqlengine.DType][2]int{
	"bigquery": {sqlengine.DT_DECIMAL: {38, 9}, sqlengine.DT_BIGDECIMAL: {76, 38}},
}

// shapeOf reads a type; its kind is unknown for a type the rules don't compare (STRUCT, GEOGRAPHY, an array of
// those, a decimal of unknown precision), which the database checks on insert as it does today.
func shapeOf(t, dialect string) shape {
	dt := ParseColumnType(t, dialect)
	if t == "" || dt == nil {
		return shape{}
	}
	d := dt.DTypeOf()
	s := shape{rendered: render(t, dialect)}
	params := typeParams(dt, dialect)
	switch {
	case intBits[d] > 0:
		s.kind, s.bits = kindInt, intBits[d]
		s.digits = intDigits[s.bits]
	case d == sqlengine.DT_FLOAT:
		s.kind, s.bits = kindFloat, 32
	case d == sqlengine.DT_DOUBLE:
		s.kind, s.bits = kindFloat, 64
	case d == sqlengine.DT_DECIMAL || d == sqlengine.DT_BIGDECIMAL:
		p, sc, ok := 0, 0, false
		if len(params) > 0 {
			p, ok, s.sized = params[0], true, true
			if len(params) > 1 {
				sc = params[1]
			}
		} else if def, known := decimalDefaults[dialect][d]; known {
			p, sc, ok = def[0], def[1], true
		}
		if !ok {
			return shape{}
		}
		s.kind, s.digits, s.scale, s.big = kindDecimal, p-sc, sc, d == sqlengine.DT_BIGDECIMAL
	case d == sqlengine.DT_BOOLEAN:
		s.kind = kindBool
	case d == sqlengine.DT_DATE || d == sqlengine.DT_DATE32:
		s.kind = kindDate
	case d == sqlengine.DT_TIME || d == sqlengine.DT_TIMETZ:
		s.kind = kindTime
	case d == sqlengine.DT_DATETIME || d == sqlengine.DT_TIMESTAMP || d == sqlengine.DT_TIMESTAMPNTZ:
		s.kind = kindTimestamp
	case d == sqlengine.DT_TIMESTAMPTZ || d == sqlengine.DT_TIMESTAMPLTZ:
		s.kind = kindTimestampTZ
	case d == sqlengine.DT_BINARY || d == sqlengine.DT_VARBINARY:
		s.kind = kindBinary
		if len(params) > 0 {
			s.length = params[0]
		}
	case d == sqlengine.DT_UUID:
		s.kind = kindUUID
	case d == sqlengine.DT_INTERVAL:
		s.kind = kindInterval
	case sqlengine.DataType_TEXT_TYPES.Has(d):
		s.kind = kindText
		if len(params) > 0 {
			s.length = params[0]
		}
	case d == sqlengine.DT_JSON || d == sqlengine.DT_JSONB:
		s.kind = kindJSON
	case d == sqlengine.DT_ARRAY:
		elems := dt.Expressions()
		if len(elems) != 1 {
			return shape{}
		}
		elem, err := elems[0].SQL(dialect, nil)
		if err != nil || shapeOf(elem, dialect).kind == kindUnknown {
			return shape{}
		}
		s.kind, s.element = kindArray, elem
	}
	return s
}

// typeParams are a type's numeric parameters, as in VARCHAR(10) or DECIMAL(10, 2); nil when one isn't a number.
func typeParams(dt *sqlengine.Expr, dialect string) []int {
	var out []int
	for _, e := range dt.Expressions() {
		text, err := e.SQL(dialect, nil)
		if err != nil {
			return nil
		}
		n, err := strconv.Atoi(text)
		if err != nil {
			return nil
		}
		out = append(out, n)
	}
	return out
}

// render writes a type as the dialect does, so spellings of one type compare equal (INTEGER and INT64 in BigQuery).
func render(t, dialect string) string {
	dt := ParseColumnType(t, dialect)
	if dt == nil {
		return ""
	}
	out, err := dt.SQL(dialect, nil)
	if err != nil {
		return ""
	}
	return out
}
