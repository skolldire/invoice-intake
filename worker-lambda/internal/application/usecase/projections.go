package usecase

import (
	"fmt"

	"github.com/skolldire/invoice-intake/worker-lambda/internal/application/port"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/domain/document"
)

func ListingFor(inv document.ExpenseDocument) port.ListingRow {
	s := inv.Summarize()
	return port.ListingRow{Month: document.MonthOf(s.Date), Sort: s.Date + "#" + string(s.ID), Summary: s}
}

func terminalRows(inv document.ExpenseDocument) port.TxRows {
	rows := port.TxRows{Listing: ListingFor(inv)}
	if d, ok := inv.MonthlyDelta(); ok {
		rows.Monthly = &d
	}
	return rows
}

func ArtifactKey(t document.TenantID, id document.ID) string {
	return fmt.Sprintf("tenants/%s/invoices/%s/extraction.json", t, id)
}
