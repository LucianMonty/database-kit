package web

import (
	"embed"
	"io/fs"
	"log"
)

//go:embed static
var staticFiles embed.FS

// StaticFS is the file system served at "/".
var StaticFS fs.FS

func init() {
	var err error
	StaticFS, err = fs.Sub(staticFiles, "static")
	if err != nil {
		log.Fatal(err)
	}
}
