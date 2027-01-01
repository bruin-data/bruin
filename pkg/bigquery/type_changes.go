package bigquery

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"cloud.google.com/go/bigquery"
	"github.com/bruin-data/bruin/pkg/byname"
)

// BigQuery's type change rules, as tested on BigQuery for every pair of column types (the 23 x 30 matrix): which
// values its insert accepts as they are, which conversions keep every value, and which ALTER COLUMN SET DATA TYPE
// changes it makes. TestPlanTypeChangeMatchesMatrix keeps them in step with the tested results.

// bqType is a GoogleSQL column type: a name with its size (STRING(10), NUMERIC(10, 2)), an array's or range's
// element, or a struct's fields.
type bqType struct {
	name   string
	params []int
	elem   *bqType
	fields []bqField
}

type bqField struct {
	name string
	typ  *bqType
}

var bqTypeAliases = map[string]string{
	"INT": "INT64", "INTEGER": "INT64", "SMALLINT": "INT64", "BIGINT": "INT64", "TINYINT": "INT64", "BYTEINT": "INT64",
	"FLOAT": "FLOAT64", "BOOLEAN": "BOOL", "DECIMAL": "NUMERIC", "BIGDECIMAL": "BIGNUMERIC",
}

// parseBQType reads a GoogleSQL type as the table read and the dry run write it; nil when it doesn't parse.
func parseBQType(s string) *bqType {
	p := &bqTypeParser{s: s}
	t := p.typ()
	if t == nil || strings.TrimSpace(p.s[p.i:]) != "" {
		return nil
	}
	return t
}

type bqTypeParser struct {
	s string
	i int
}

func (p *bqTypeParser) skip() {
	for p.i < len(p.s) && (p.s[p.i] == ' ' || p.s[p.i] == '\n' || p.s[p.i] == '\t') {
		p.i++
	}
}

func (p *bqTypeParser) eat(c byte) bool {
	p.skip()
	if p.i < len(p.s) && p.s[p.i] == c {
		p.i++
		return true
	}
	return false
}

func (p *bqTypeParser) word() string {
	p.skip()
	if p.i < len(p.s) && p.s[p.i] == '`' {
		end := strings.IndexByte(p.s[p.i+1:], '`')
		if end < 0 {
			return ""
		}
		w := p.s[p.i+1 : p.i+1+end]
		p.i += end + 2
		return w
	}
	start := p.i
	for p.i < len(p.s) {
		c := p.s[p.i]
		if c == '_' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' {
			p.i++
			continue
		}
		break
	}
	return p.s[start:p.i]
}

func (p *bqTypeParser) typ() *bqType {
	name := strings.ToUpper(p.word())
	if name == "" {
		return nil
	}
	if a, ok := bqTypeAliases[name]; ok {
		name = a
	}
	t := &bqType{name: name}
	switch name {
	case "ARRAY", "RANGE":
		if !p.eat('<') {
			return nil
		}
		if t.elem = p.typ(); t.elem == nil || !p.eat('>') {
			return nil
		}
	case "STRUCT":
		if !p.eat('<') {
			return nil
		}
		for {
			f := p.word()
			ft := p.typ()
			if f == "" || ft == nil {
				return nil
			}
			t.fields = append(t.fields, bqField{name: f, typ: ft})
			if p.eat('>') {
				break
			}
			if !p.eat(',') {
				return nil
			}
		}
	default:
		if p.eat('(') {
			for {
				p.skip()
				start := p.i
				for p.i < len(p.s) && p.s[p.i] >= '0' && p.s[p.i] <= '9' {
					p.i++
				}
				n, err := strconv.Atoi(p.s[start:p.i])
				if err != nil {
					return nil
				}
				t.params = append(t.params, n)
				if p.eat(')') {
					break
				}
				if !p.eat(',') {
					return nil
				}
			}
		}
	}
	return t
}

// String writes the type in GoogleSQL, with a struct's field names quoted.
func (t *bqType) String() string {
	switch t.name {
	case "ARRAY", "RANGE":
		return t.name + "<" + t.elem.String() + ">"
	case "STRUCT":
		fields := make([]string, len(t.fields))
		for i, f := range t.fields {
			fields[i] = "`" + f.name + "` " + f.typ.String()
		}
		return "STRUCT<" + strings.Join(fields, ", ") + ">"
	}
	if len(t.params) == 0 {
		return t.name
	}
	ps := make([]string, len(t.params))
	for i, p := range t.params {
		ps[i] = strconv.Itoa(p)
	}
	return t.name + "(" + strings.Join(ps, ", ") + ")"
}

func (t *bqType) equal(o *bqType) bool {
	return t.String() == o.String()
}

func (t *bqType) isArray() bool  { return t.name == "ARRAY" }
func (t *bqType) isStruct() bool { return t.name == "STRUCT" }

// sized: the type, or an array's element, has a length or precision.
func (t *bqType) sized() bool {
	if t.isArray() {
		return t.elem.sized()
	}
	return len(t.params) > 0
}

// unsized drops the lengths and precisions, an array's element's too.
func (t *bqType) unsized() *bqType {
	switch {
	case t.isArray():
		return &bqType{name: "ARRAY", elem: t.elem.unsized()}
	case len(t.params) > 0:
		return &bqType{name: t.name}
	}
	return t
}

// textual: STRING or an array of STRING, sized or not.
func (t *bqType) textual() bool {
	if t.isArray() {
		return t.elem.name == "STRING"
	}
	return t.name == "STRING"
}

// nested: JSON, a struct or an array, whose values are kept as JSON rather than as text.
func (t *bqType) nested() bool {
	return t.name == "JSON" || t.isStruct() || t.isArray()
}

var bqNumbers = map[string]bool{"INT64": true, "NUMERIC": true, "BIGNUMERIC": true}

// digits gives a number type's integer digits and scale (INT64 holds 19 digits, NUMERIC 29.9, BIGNUMERIC 38.38).
func (t *bqType) digits() (integer, scale int, ok bool) {
	switch t.name {
	case "INT64":
		return 19, 0, true
	case "NUMERIC":
		if len(t.params) > 0 {
			return t.params[0] - param(t.params, 1), param(t.params, 1), true
		}
		return 29, 9, true
	case "BIGNUMERIC":
		if len(t.params) > 0 {
			return t.params[0] - param(t.params, 1), param(t.params, 1), true
		}
		return 38, 38, true
	}
	return 0, 0, false
}

func param(ps []int, i int) int {
	if i < len(ps) {
		return ps[i]
	}
	return 0
}

// holdsNumber: every value of number type q fits number column c exactly.
func holdsNumber(c, q *bqType) bool {
	ci, cs, ok1 := c.digits()
	qi, qs, ok2 := q.digits()
	return ok1 && ok2 && ci >= qi && cs >= qs
}

// bqInsertCoercions are the scalar types BigQuery's insert writes into a column of another type, as tested.
var bqInsertCoercions = map[string][]string{
	"INT64":      {"NUMERIC", "BIGNUMERIC", "FLOAT64"},
	"NUMERIC":    {"BIGNUMERIC", "FLOAT64"},
	"BIGNUMERIC": {"FLOAT64"},
	"DATE":       {"DATETIME"},
}

// takesAsIs: BigQuery's insert writes the query's values into the column as they are, each one exactly (a FLOAT64
// column rounds a number with more digits, as BigQuery does today).
func takesAsIs(c, q *bqType) bool {
	if c.isArray() || q.isArray() || c.isStruct() || q.isStruct() || q.sized() {
		return false
	}
	accepted := c.name == q.name && (c.name == "NUMERIC" || c.name == "BIGNUMERIC")
	for _, to := range bqInsertCoercions[q.name] {
		accepted = accepted || to == c.name
	}
	if !accepted {
		return false
	}
	if c.name == "FLOAT64" || !c.sized() {
		return true
	}
	return holdsNumber(c, q)
}

// bqExact are the conversions, between unsized scalar types, that keep every value (tested with each type's edge
// values, converted and back). JSON keeps every digit with TO_JSON(…, stringify_wide_numbers=>TRUE).
var bqExact = map[string][]string{
	"INT64":       {"NUMERIC", "BIGNUMERIC", "STRING", "JSON"},
	"NUMERIC":     {"BIGNUMERIC", "STRING", "JSON"},
	"BIGNUMERIC":  {"STRING", "JSON"},
	"FLOAT64":     {"STRING", "JSON"},
	"BOOL":        {"INT64", "STRING", "JSON"},
	"STRING":      {"BYTES", "JSON"},
	"BYTES":       {"JSON"},
	"DATE":        {"DATETIME", "TIMESTAMP", "STRING", "JSON"},
	"DATETIME":    {"TIMESTAMP", "STRING", "JSON"},
	"TIME":        {"STRING", "JSON"},
	"TIMESTAMP":   {"DATETIME", "STRING", "JSON"},
	"INTERVAL":    {"STRING", "JSON"},
	"JSON":        {"STRING"},
	"GEOGRAPHY":   {"STRING", "JSON"},
	"RANGE<DATE>": {"STRING", "JSON"},
}

// exact: every value of type s converts to type t and back unchanged, sizes aside.
func exact(s, t *bqType) bool {
	s, t = s.unsized(), t.unsized()
	if s.equal(t) {
		return true
	}
	switch {
	case s.isStruct():
		if t.name != "JSON" {
			return false
		}
		for _, f := range s.fields {
			if !exact(f.typ, t) {
				return false
			}
		}
		return true
	case s.isArray():
		if t.name == "JSON" {
			return exact(s.elem, t)
		}
		return t.isArray() && exact(s.elem, t.elem)
	case t.isArray() || t.isStruct():
		return false
	}
	for _, to := range bqExact[s.String()] {
		if to == t.String() {
			return true
		}
	}
	return false
}

// alterable: ALTER COLUMN SET DATA TYPE changes column type c to t (tested): INT64 and NUMERIC to a wider number,
// and a type, or an array's element, to a larger or no length or precision.
func alterable(c, t *bqType) bool {
	if c.isArray() && t.isArray() {
		return c.elem.sized() && alterable(c.elem, t.elem) && c.elem.name == t.elem.name
	}
	if c.isArray() || t.isArray() || c.isStruct() || t.isStruct() {
		return false
	}
	switch {
	case c.name == "INT64":
		return !t.sized() && (t.name == "NUMERIC" || t.name == "BIGNUMERIC" || t.name == "FLOAT64")
	case c.name == "NUMERIC" && (t.name == "BIGNUMERIC" || t.name == "FLOAT64"):
		return t.name == "FLOAT64" || !t.sized() || holdsNumber(t, c)
	case c.name != t.name || !c.sized():
		return false
	case !t.sized():
		return true
	case c.name == "NUMERIC" || c.name == "BIGNUMERIC":
		return holdsNumber(t, c)
	}
	return t.params[0] >= c.params[0]
}

// bqTyped are the typed columns a pair can share, tried in this order before STRING and JSON.
var bqTyped = []string{"BOOL", "INT64", "NUMERIC", "BIGNUMERIC", "FLOAT64", "DATE", "DATETIME", "TIMESTAMP", "TIME", "INTERVAL", "RANGE<DATE>", "GEOGRAPHY", "BYTES"}

// PlanTypeChange decides how a column of type from takes the query's type to, by BigQuery's tested rules: nothing
// (its insert takes the values as they are), a CAST of the query's value, a struct's new fields, an ALTER, or a
// rebuild of the table with the smallest type that holds every old and new value exactly. ok is false when nothing
// changes; an error is a pair it can't plan, such as a type it doesn't read.
func PlanTypeChange(column, from, to string) (ch byname.TypeChange, ok bool, err error) {
	c, q := parseBQType(from), parseBQType(to)
	if c == nil || q == nil {
		return ch, false, fmt.Errorf("Bruin can't read the types of column %s: %s in the table, %s in the query", column, from, to)
	}
	if c.equal(q) || takesAsIs(c, q) {
		return ch, false, nil
	}
	ch = byname.TypeChange{Column: column, From: from, To: q.String()}
	plan := func(t *bqType, lossy bool) (byname.TypeChange, bool, error) {
		ch.To, ch.Lossy, ch.Action = t.String(), lossy, byname.ChangeRebuild
		ch.Convert = !q.equal(t) && !takesAsIs(t, q)
		if alterable(c, t) {
			ch.Action = byname.ChangeAlter
		}
		return ch, true, nil
	}
	cu, qu := c, q
	if cu.isArray() && qu.isArray() {
		cu, qu = cu.elem, qu.elem
	}
	switch {
	case bqNumbers[cu.name] && qu.name == "FLOAT64":
		// a number column fed FLOAT64 becomes FLOAT64, as BigQuery's own ALTER: values past 15 digits round
		return plan(q, true)
	case cu.name == "FLOAT64" && bqNumbers[qu.name]:
		ch.To, ch.Lossy, ch.Action = c.String(), true, byname.ChangeCast // the rounding BigQuery's insert does
		return ch, true, nil
	case c.isStruct() && q.isStruct():
		if addsFields(c, q) {
			ch.Action = byname.ChangeAddFields
			return ch, true, nil
		}
		if leavesOutFields(c, q) {
			ch.To, ch.Action = c.String(), byname.ChangeCast
			return ch, true, nil
		}
	}
	if !c.sized() && exact(q, c) {
		ch.To, ch.Lossy, ch.Action = c.String(), c.textual(), byname.ChangeCast
		return ch, true, nil
	}
	var candidates []*bqType
	if c.sized() {
		candidates = append(candidates, c.unsized())
	}
	candidates = append(candidates, q)
	if c.isArray() && q.isArray() {
		for _, n := range append(append([]string{}, bqTyped...), "STRING") {
			candidates = append(candidates, &bqType{name: "ARRAY", elem: parseBQType(n)})
		}
	}
	for _, n := range bqTyped {
		candidates = append(candidates, parseBQType(n))
	}
	last := []string{"STRING", "JSON"}
	if c.nested() || q.nested() {
		last = []string{"JSON", "STRING"}
	}
	for _, n := range last {
		candidates = append(candidates, parseBQType(n))
	}
	for _, t := range candidates {
		if !t.equal(c) && exact(c, t) && exact(q, t) {
			return plan(t, t.textual() && !(c.textual() && q.textual()))
		}
	}
	return ch, false, fmt.Errorf("no BigQuery type holds both the table's %s and the query's %s for column %s", from, to, column)
}

// addsFields: the query's struct has the column's fields, in order and of the same types, then new ones.
func addsFields(c, q *bqType) bool {
	if len(q.fields) <= len(c.fields) {
		return false
	}
	for i, f := range c.fields {
		if !strings.EqualFold(f.name, q.fields[i].name) || !f.typ.equal(q.fields[i].typ) {
			return false
		}
	}
	return true
}

// leavesOutFields: the query's struct has some of the column's fields, in their order and of the same types.
func leavesOutFields(c, q *bqType) bool {
	if len(q.fields) == 0 || len(q.fields) >= len(c.fields) {
		return false
	}
	j := 0
	for _, f := range c.fields {
		if j < len(q.fields) && strings.EqualFold(f.name, q.fields[j].name) {
			if !f.typ.equal(q.fields[j].typ) {
				return false
			}
			j++
		}
	}
	return j == len(q.fields)
}

// PlanTypeChanges plans each column's change by PlanTypeChange, then checks the table's partitioning, clustering and
// key constraints, from the table read the check already made: BigQuery changes no partition or key column's type,
// and clusters on no FLOAT64, JSON, BYTES, array or struct column.
func (d *Client) PlanTypeChanges(ctx context.Context, table string, columns []byname.TypeChange) ([]byname.TypeChange, error) {
	var changes []byname.TypeChange
	for _, col := range columns {
		ch, ok, err := PlanTypeChange(col.Column, col.From, col.Query)
		if err != nil {
			return nil, err
		}
		if ok {
			ch.Query = col.Query
			if ch.Action == byname.ChangeCast || ch.Convert {
				ch.Value = valueOf(ch)
			}
			changes = append(changes, ch)
		}
	}
	if len(changes) == 0 {
		return nil, nil
	}
	meta, err := d.tableMetadata(ctx, table)
	if err != nil {
		return nil, err
	}
	for i := range changes {
		changes[i].Fields = changes[i].Action == byname.ChangeAddFields || leavesOutRequired(changes[i], meta)
	}
	if err := guardTypeChanges(changes, tableKeys(meta)); err != nil {
		return nil, err
	}
	for _, ch := range changes {
		if ch.Action != byname.ChangeRebuild {
			continue
		}
		why, err := d.rebuildProblem(ctx, table, meta)
		if err != nil {
			return nil, err
		}
		if why != "" {
			return nil, fmt.Errorf("the query's column %s (%s) doesn't fit the table's type %s, and taking it means rebuilding the table as %s, which Bruin doesn't do for this table: %s. CAST it in the query: %s, or run a full refresh",
				ch.Column, ch.Query, ch.From, ch.To, why, byname.ConvertHint(ch.Column, ch.From, "bigquery"))
		}
		break
	}
	return changes, nil
}

// leavesOutRequired: the change fills a struct's missing fields with NULL and one of them is NOT NULL.
func leavesOutRequired(ch byname.TypeChange, meta *bigquery.TableMetadata) bool {
	f := topField(meta, ch.Column)
	q := parseBQType(ch.Query)
	if f == nil || q == nil || ch.Action != byname.ChangeCast || !q.isStruct() || f.Type != bigquery.RecordFieldType {
		return false
	}
	for _, sub := range f.Schema {
		if sub.Required && !hasField(q, sub.Name) {
			return true
		}
	}
	return false
}

func topField(meta *bigquery.TableMetadata, name string) *bigquery.FieldSchema {
	if meta == nil {
		return nil
	}
	for _, f := range meta.Schema {
		if strings.EqualFold(f.Name, name) {
			return f
		}
	}
	return nil
}

func hasField(t *bqType, name string) bool {
	for _, f := range t.fields {
		if strings.EqualFold(f.name, name) {
			return true
		}
	}
	return false
}

// ChangeStructFields adds each change's new struct fields and drops NOT NULL from the struct fields the query leaves
// out, in one schema update of the table: BigQuery's SQL changes no field inside a struct. The update names the
// table's version it read, so a concurrent change fails it rather than being overwritten.
func (d *Client) ChangeStructFields(ctx context.Context, table string, changes []byname.TypeChange) error {
	projectID, datasetID, tableID, err := d.relationRef(table)
	if err != nil {
		return err
	}
	if err := d.ensureClientInitialized(ctx); err != nil {
		return err
	}
	ref := d.client.DatasetInProject(projectID, datasetID).Table(tableID)
	meta, err := ref.Metadata(ctx)
	if err != nil {
		return fmt.Errorf("failed to read table '%s' to change its struct fields: %w", table, err)
	}
	schema, err := withStructFields(meta.Schema, changes)
	if err != nil {
		return err
	}
	if _, err := ref.Update(ctx, bigquery.TableMetadataToUpdate{Schema: schema}, meta.ETag); err != nil {
		return fmt.Errorf("failed to change the struct fields of table '%s': %w", table, err)
	}
	return nil
}

// withStructFields is the schema with the changes' struct fields added or made nullable; the rest is copied.
func withStructFields(schema bigquery.Schema, changes []byname.TypeChange) (bigquery.Schema, error) {
	out := make(bigquery.Schema, len(schema))
	for i, f := range schema {
		c := *f
		out[i] = &c
	}
	for _, ch := range changes {
		if !ch.Fields {
			continue
		}
		q := parseBQType(ch.Query)
		var f *bigquery.FieldSchema
		for _, o := range out {
			if strings.EqualFold(o.Name, ch.Column) {
				f = o
			}
		}
		if q == nil || !q.isStruct() || f == nil || f.Type != bigquery.RecordFieldType {
			return nil, fmt.Errorf("Bruin can't change the struct fields of column %s: it isn't a struct in the table", ch.Column)
		}
		subs := make(bigquery.Schema, len(f.Schema))
		for i, sub := range f.Schema {
			c := *sub
			if c.Required && !hasField(q, c.Name) {
				c.Required = false
			}
			subs[i] = &c
		}
		if ch.Action == byname.ChangeAddFields {
			for _, nf := range q.fields[len(subs):] {
				fs, err := schemaField(nf.name, nf.typ)
				if err != nil {
					return nil, err
				}
				subs = append(subs, fs)
			}
		}
		f.Schema = subs
	}
	return out, nil
}

// bqFieldTypes are the API's field types for GoogleSQL's scalar types.
var bqFieldTypes = map[string]bigquery.FieldType{
	"INT64": bigquery.IntegerFieldType, "FLOAT64": bigquery.FloatFieldType, "BOOL": bigquery.BooleanFieldType,
	"STRING": bigquery.StringFieldType, "BYTES": bigquery.BytesFieldType, "NUMERIC": bigquery.NumericFieldType,
	"BIGNUMERIC": bigquery.BigNumericFieldType, "DATE": bigquery.DateFieldType, "DATETIME": bigquery.DateTimeFieldType,
	"TIME": bigquery.TimeFieldType, "TIMESTAMP": bigquery.TimestampFieldType, "GEOGRAPHY": bigquery.GeographyFieldType,
	"INTERVAL": bigquery.IntervalFieldType, "JSON": bigquery.JSONFieldType,
}

// schemaField is the API's schema field, nullable, for a column or struct field of type t.
func schemaField(name string, t *bqType) (*bigquery.FieldSchema, error) {
	f := &bigquery.FieldSchema{Name: name}
	if t.isArray() {
		if t.elem.isArray() {
			return nil, fmt.Errorf("BigQuery has no array of arrays (%s)", t)
		}
		el, err := schemaField(name, t.elem)
		if err != nil {
			return nil, err
		}
		el.Repeated = true
		return el, nil
	}
	switch t.name {
	case "STRUCT":
		f.Type = bigquery.RecordFieldType
		for _, sub := range t.fields {
			fs, err := schemaField(sub.name, sub.typ)
			if err != nil {
				return nil, err
			}
			f.Schema = append(f.Schema, fs)
		}
	case "RANGE":
		f.Type = bigquery.RangeFieldType
		f.RangeElementType = &bigquery.RangeElementType{Type: bqFieldTypes[t.elem.name]}
	default:
		ft, ok := bqFieldTypes[t.name]
		if !ok {
			return nil, fmt.Errorf("Bruin can't write the BigQuery type %s", t)
		}
		f.Type = ft
		switch {
		case (t.name == "STRING" || t.name == "BYTES") && len(t.params) > 0:
			f.MaxLength = int64(t.params[0])
		case (t.name == "NUMERIC" || t.name == "BIGNUMERIC") && len(t.params) > 0:
			f.Precision, f.Scale = int64(t.params[0]), int64(param(t.params, 1))
		}
	}
	return f, nil
}

// keyColumns are a table's columns whose type BigQuery won't change, and those it clusters on.
type keyColumns struct {
	fixed   map[string]string // column name, lower case: why
	cluster map[string]bool
}

func tableKeys(meta *bigquery.TableMetadata) keyColumns {
	k := keyColumns{fixed: map[string]string{}, cluster: map[string]bool{}}
	if meta == nil {
		return k
	}
	if meta.TimePartitioning != nil && meta.TimePartitioning.Field != "" {
		k.fixed[strings.ToLower(meta.TimePartitioning.Field)] = "partitions the table"
	}
	if meta.RangePartitioning != nil && meta.RangePartitioning.Field != "" {
		k.fixed[strings.ToLower(meta.RangePartitioning.Field)] = "partitions the table"
	}
	if tc := meta.TableConstraints; tc != nil {
		if tc.PrimaryKey != nil {
			for _, c := range tc.PrimaryKey.Columns {
				k.fixed[strings.ToLower(c)] = "is in the table's primary key"
			}
		}
		for _, fk := range tc.ForeignKeys {
			for _, u := range fk.ColumnReferences {
				k.fixed[strings.ToLower(u.ReferencingColumn)] = "is in a foreign key"
			}
		}
	}
	if meta.Clustering != nil {
		for _, c := range meta.Clustering.Fields {
			k.cluster[strings.ToLower(c)] = true
		}
	}
	return k
}

// bqClusterTypes are the types BigQuery clusters on.
var bqClusterTypes = map[string]bool{
	"STRING": true, "INT64": true, "NUMERIC": true, "BIGNUMERIC": true, "BOOL": true, "DATE": true, "DATETIME": true,
	"TIMESTAMP": true, "GEOGRAPHY": true, "RANGE": true,
}

func guardTypeChanges(changes []byname.TypeChange, k keyColumns) error {
	for _, ch := range changes {
		if ch.Action == byname.ChangeCast {
			continue // the table stays as it is
		}
		name := strings.ToLower(ch.Column)
		if why, ok := k.fixed[name]; ok {
			return fmt.Errorf("the query's column %s (%s) doesn't fit the table's type %s, and BigQuery can't change its type: the column %s. CAST it in the query: %s, or run a full refresh",
				ch.Column, ch.Query, ch.From, why, byname.ConvertHint(ch.Column, ch.From, "bigquery"))
		}
		if t := parseBQType(ch.To); k.cluster[name] && (t == nil || !bqClusterTypes[t.name]) {
			return fmt.Errorf("the query's column %s (%s) doesn't fit the table's type %s, and BigQuery can't cluster on it as %s. CAST it in the query: %s, or run a full refresh",
				ch.Column, ch.Query, ch.From, ch.To, byname.ConvertHint(ch.Column, ch.From, "bigquery"))
		}
	}
	return nil
}

// convertValue writes the expression that turns e, of the query's type q, into type t with the conversions the
// tested matrix used: TO_JSON keeping every digit, an array element by element in order, a geography as WKT text.
func convertValue(e string, q, t *bqType) string {
	switch {
	case q.unsized().equal(t.unsized()):
		return e
	case t.name == "JSON":
		return "TO_JSON(" + e + ", stringify_wide_numbers=>TRUE)"
	case t.name == "STRING" && q.nested():
		return "TO_JSON_STRING(" + e + ")"
	case t.name == "STRING" && q.name == "GEOGRAPHY":
		return "ST_ASTEXT(" + e + ")"
	case t.isArray() && q.isArray():
		return "ARRAY(SELECT " + convertValue("x", q.elem, t.elem) + " FROM UNNEST(" + e + ") AS x WITH OFFSET AS o ORDER BY o)"
	}
	return "CAST(" + e + " AS " + t.unsized().String() + ")"
}

// ConvertQuery gives the query with the values the planned changes convert, each column in its place:
// SELECT * REPLACE (…) FROM (query). The query is unchanged when none is converted.
func ConvertQuery(query string, changes []byname.TypeChange) string {
	var replaced []string
	for _, ch := range changes {
		if ch.Value == "" {
			continue
		}
		name, err := byname.QuoteColumn(ch.Column, "bigquery")
		if err != nil {
			name = "`" + ch.Column + "`"
		}
		replaced = append(replaced, ch.Value+" AS "+name)
	}
	if len(replaced) == 0 {
		return query
	}
	body := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(query), ";"))
	// the ")" goes on its own line so a trailing "--" comment in the query can't hide it
	return "SELECT * REPLACE (" + strings.Join(replaced, ", ") + ") FROM (\n" + body + "\n)"
}

// valueOf is the change's conversion of the quoted column, or empty for one Bruin can't write.
func valueOf(ch byname.TypeChange) string {
	q, t := parseBQType(ch.Query), parseBQType(ch.To)
	name, err := byname.QuoteColumn(ch.Column, "bigquery")
	if q == nil || t == nil || err != nil {
		return ""
	}
	if q.isStruct() && t.isStruct() {
		return fillFields(name, q, t)
	}
	return convertValue(name, q, t)
}

// fillFields gives struct e, of the query's struct q, the column's struct t: its fields in t's order, those q leaves
// out as NULL. A NULL struct stays NULL.
func fillFields(e string, q, t *bqType) string {
	parts := make([]string, len(t.fields))
	for i, f := range t.fields {
		name := "`" + f.name + "`"
		if hasField(q, f.name) {
			parts[i] = e + "." + name + " AS " + name
		} else {
			parts[i] = "CAST(NULL AS " + f.typ.String() + ") AS " + name
		}
	}
	return "IF(" + e + " IS NULL, NULL, STRUCT(" + strings.Join(parts, ", ") + "))"
}
