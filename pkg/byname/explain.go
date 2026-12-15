package byname

import (
	"errors"
	"fmt"
)

// MoreInfo ends every by-name warning.
const MoreInfo = "More info: https://getbruin.com/changelog/insert-by-column-name/"

// Problem is a check failure as the asset owner reads it: what is wrong and what to do (may be empty).
type Problem struct {
	What, Todo string
	Err        error
}

func (p *Problem) Error() string {
	msg := "cannot insert by column name: " + p.What + "."
	if p.Todo != "" {
		msg += " " + p.Todo
	}
	return msg
}

func (p *Problem) Unwrap() error { return p.Err }

// Warning is the text printed after "warning: " while the asset still inserts by position.
func (p *Problem) Warning() string {
	msg := p.What + ".\n"
	if p.Todo != "" {
		msg += p.Todo + "\n"
	}
	return msg + MoreInfo
}

// Explain turns an error from the check into a Problem.
func Explain(err error) *Problem {
	var p *Problem
	var se *StarError
	var nt *NeedsTablesError
	var nn *NoNamesError
	switch {
	case errors.As(err, &p):
		return p
	case errors.As(err, &se):
		return &Problem{What: se.Error(), Todo: "List the columns instead of * if you can.", Err: err}
	case errors.As(err, &nt):
		return &Problem{What: (&StarError{Detail: "it needs the columns of tables with no SQL in the pipeline"}).Error(), Todo: "List the columns instead of * if you can.", Err: err}
	case errors.As(err, &nn) && nn.Reason == noName:
		return &Problem{What: "a column has no name", Todo: "Add AS <name> to it, using the table's column name.", Err: err}
	case errors.As(err, &nn) && nn.duplicate != "":
		return &Problem{What: fmt.Sprintf("the column %q appears twice", nn.duplicate), Todo: "Alias one of them with the table's column name.", Err: err}
	case errors.As(err, &nn):
		return &Problem{What: "Bruin can't read this query's column names (" + nn.Reason + ")", Err: err}
	}
	return &Problem{What: "Bruin couldn't check this asset: " + err.Error(), Err: err}
}
