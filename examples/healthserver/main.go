// Command healthserver is a tiny fake service for the README walkthrough. It
// is not part of the Landlady control plane; it only gives the health monitor
// a real HTTP endpoint to probe.
package main

import (
	"log"
	"net/http"
	"time"
)

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"status":"ok"}` + "\n"))
	})

	server := &http.Server{
		Addr:              "127.0.0.1:18081",
		Handler:           mux,
		ReadHeaderTimeout: 3 * time.Second,
	}
	log.Printf("demo health server listening on http://%s/healthz (Ctrl+C to stop)", server.Addr)
	log.Fatal(server.ListenAndServe())
}
