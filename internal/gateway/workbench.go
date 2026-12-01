package gateway

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed workbench/*
var workbench embed.FS

func registerWorkbench(mux *http.ServeMux) {
	assets, err := fs.Sub(workbench, "workbench")
	if err != nil {
		panic(err)
	}
	files := http.FileServerFS(assets)
	serve := func(response http.ResponseWriter, request *http.Request) {
		header := response.Header()
		header.Set("Cache-Control", "no-store")
		header.Set("X-Content-Type-Options", "nosniff")
		header.Set("Referrer-Policy", "no-referrer")
		header.Set("Content-Security-Policy", "default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'")
		files.ServeHTTP(response, request)
	}
	mux.HandleFunc("GET /{$}", serve)
	mux.HandleFunc("GET /workbench.js", serve)
	mux.HandleFunc("GET /disaster.js", serve)
	mux.HandleFunc("GET /tiers.js", serve)
	mux.HandleFunc("GET /physical.js", serve)
	mux.HandleFunc("GET /workbench.css", serve)
}
