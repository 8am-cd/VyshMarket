package main

import (
	"vyshmarket/internal/api"
	"vyshmarket/internal/orders"
)

func main() { api.Process(orders.Run) }
