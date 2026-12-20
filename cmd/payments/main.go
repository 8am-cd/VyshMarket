package main

import (
	"vyshmarket/internal/api"
	"vyshmarket/internal/payments"
)

func main() { api.Process(payments.Run) }
