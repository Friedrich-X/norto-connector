// norto-fake ist die Norto-Gegenstelle zum lokalen Ausprobieren (nicht für Produktion).
//
//	go run ./cmd/norto-fake --addr :8080
//	NORTO_URL=http://localhost:8080 NORTO_ENROLL_CODE=<code> norto-connector once
//	curl localhost:8080/fake/state
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"

	"github.com/Friedrich-X/norto-connector/internal/fake"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "Adresse")
	flag.Parse()
	s := fake.New()
	fmt.Printf("norto-fake auf http://%s\nKopplungscode: %s (neuer: curl -X POST http://%s/fake/code)\nStand: curl http://%s/fake/state\n", *addr, s.Code(), *addr, *addr)
	log.Fatal(http.ListenAndServe(*addr, s))
}
