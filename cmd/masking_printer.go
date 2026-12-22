package cmd

import (
	"fmt"
	"io"
	"strings"

	"github.com/bruin-data/bruin/pkg/mask"
	"github.com/fatih/color"
)

// maskingPrinter is a color printer that hides credentials before printing.
// Errors are its main input, and database drivers put whole DSNs, secrets
// included, into the errors they return.
type maskingPrinter struct {
	*color.Color
}

func (p maskingPrinter) Print(a ...any) (int, error) {
	return p.Color.Print(mask.String(fmt.Sprint(a...)))
}

func (p maskingPrinter) Printf(format string, a ...any) (int, error) {
	return p.Color.Print(mask.String(fmt.Sprintf(format, a...)))
}

func (p maskingPrinter) Println(a ...any) (int, error) {
	return p.Color.Println(mask.String(strings.TrimSuffix(fmt.Sprintln(a...), "\n")))
}

func (p maskingPrinter) Fprintf(w io.Writer, format string, a ...any) (int, error) {
	return p.Color.Fprint(w, mask.String(fmt.Sprintf(format, a...)))
}
