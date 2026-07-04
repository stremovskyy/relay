// Package contracts contains the payment service contracts, not implementations.
package contracts

import (
	"errors"

	"github.com/stremovskyy/relay"
)

//go:generate go run github.com/stremovskyy/relay/cmd/relaygen -file contracts.go -out relay_gen.go
//relay:plan Pay Request Completed

//relay:service banker
type Banker interface {
	Charge(relay.Call, Request) (Charged, error)
}

//relay:service receipts
type Receipts interface {
	Register(relay.Call, Charged) (Completed, error)
}

//relay:service notifier
type Notifier interface {
	PaymentSucceeded(relay.Call, Completed) (Submission, error)
}

type Request struct {
	PaymentID   string `json:"payment_id"`
	CustomerID  string `json:"customer_id"`
	AmountMinor int64  `json:"amount_minor"`
	Currency    string `json:"currency"`
	MethodRef   string `json:"method_ref"`
	Items       []Item `json:"items"`
}

func (r Request) Validate() error {
	if r.PaymentID == "" || r.CustomerID == "" || r.AmountMinor <= 0 || r.Currency == "" || r.MethodRef == "" ||
		len(r.Items) == 0 {
		return errors.New("invalid payment request")
	}

	var sum int64

	for _, item := range r.Items {
		if item.SKU == "" || item.Quantity <= 0 || item.UnitMinor < 0 {
			return errors.New("invalid fiscal item")
		}

		if item.UnitMinor > r.AmountMinor/item.Quantity {
			return errors.New("item total exceeds payment")
		}

		total := item.Quantity * item.UnitMinor

		if sum > r.AmountMinor-total {
			return errors.New("items exceed payment")
		}

		sum += total
	}

	if sum != r.AmountMinor {
		return errors.New("fiscal items do not match payment total")
	}

	return nil
}

type Item struct {
	SKU       string `json:"sku"`
	Quantity  int64  `json:"quantity"`
	UnitMinor int64  `json:"unit_minor"`
}
type Charged struct {
	PaymentID         string `json:"payment_id"`
	CustomerID        string `json:"customer_id"`
	AmountMinor       int64  `json:"amount_minor"`
	Currency          string `json:"currency"`
	ProviderPaymentID string `json:"provider_payment_id"`
	Items             []Item `json:"items"`
}

func (c Charged) Validate() error {
	if c.PaymentID == "" || c.ProviderPaymentID == "" || c.AmountMinor <= 0 || len(c.Items) == 0 {
		return errors.New("payment not confirmed")
	}

	return nil
}

type Completed struct {
	PaymentID   string `json:"payment_id"`
	CustomerID  string `json:"customer_id"`
	ReceiptID   string `json:"receipt_id"`
	AmountMinor int64  `json:"amount_minor"`
	Currency    string `json:"currency"`
}

func (c Completed) Validate() error {
	if c.PaymentID == "" || c.ReceiptID == "" {
		return errors.New("payment and receipt confirmation are required")
	}

	return nil
}

type Submission struct {
	ProviderMessageID string `json:"provider_message_id"`
}

func (s Submission) Validate() error {
	if s.ProviderMessageID == "" {
		return errors.New("push submission not confirmed")
	}

	return nil
}
