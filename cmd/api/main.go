package main

import (
	"log"
	"net/http"

	"github.com/thiruvishagan10/forguequeue/internal/http-api"
)

func main() {
	server := httpapi.NewServer()

	const address = ":8080"

	log.Printf("Forge Queue API starting on %s", address)

	if err := http.ListenAndServe(
		address,
		server.Handler(),
	); err != nil {
		log.Fatal(err)
	}
}
