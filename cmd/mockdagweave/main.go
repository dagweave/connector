// Command mockdagweave runs the mock dagweave-core backend used for local
// development and tests. See internal/mockdagweave for details.
package main

import (
	"flag"
	"log"

	"github.com/dagweave/connector/internal/mockdagweave"
)

func main() {
	addr := flag.String("addr", ":8080", "address to listen on")
	flag.Parse()

	log.Printf("mock dagweave listening on %s", *addr)
	if err := mockdagweave.New(*addr).ListenAndServe(); err != nil {
		log.Fatal(err)
	}
}
