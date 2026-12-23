// Command echo is a stand-in for a real service, for trying the gateway out.
package main

import (
	"encoding/json"
	"log"
	"net/http"
	"os"
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: echo <address>")
	}
	addr := os.Args[1]
	http.HandleFunc("/healthz", func(http.ResponseWriter, *http.Request) {})
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"served_by": addr, "path": r.URL.Path, "client": r.Header.Get("X-Client-Name")})
	})
	log.Println("echo service on", addr)
	log.Fatal(http.ListenAndServe(addr, nil))
}
