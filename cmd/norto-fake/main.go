// norto-fake is a Norto server for local testing (not for production).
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
	"os"

	"github.com/Friedrich-X/norto-connector/internal/fake"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "listen address")
	code := flag.String("code", "", "fixed enrollment code, e.g. for a test setup (random otherwise)")
	show := flag.Bool("show", false, "print every request and every decrypted batch")
	flag.Parse()
	s := fake.New()
	if *show {
		s.Log = os.Stdout
	}
	c := s.Code()
	if *code != "" {
		c = s.AddCode(*code)
	}
	fmt.Printf("norto-fake on http://%s\nenrollment code: %s (new one: curl -X POST http://%s/fake/code)\nstate: curl http://%s/fake/state\n", *addr, c, *addr, *addr)
	log.Fatal(http.ListenAndServe(*addr, s))
}
