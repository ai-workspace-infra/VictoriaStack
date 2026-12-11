//go:build linux

package main

import (
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"syscall"
	"time"
)

func main() {
	port := flag.Int("port", 18428, "loopback HTTP port")
	mount := flag.String("mount", "/srv/victoria_archive", "FUSE mount point")
	mode := flag.String("mode", "ingest", "server mode: ingest or read")
	concurrency := flag.Int("concurrency", defaultSlotLimit, "concurrent archive writes per telemetry signal")
	authConfig := flag.String("auth-config", "", "optional vmauth-compatible Basic Auth config file")
	flag.Parse()

	var users []basicUser
	if *authConfig != "" {
		loaded, err := loadAuthUsers(*authConfig)
		if err != nil {
			log.Fatal(err)
		}
		users = loaded
	}

	root, err := os.OpenRoot(*mount)
	if err != nil {
		log.Fatal(err)
	}
	defer root.Close()
	if err := requireFuse(root); err != nil {
		log.Fatal(err)
	}

	var handler http.Handler
	switch *mode {
	case "ingest":
		handler = newGatewayWithAuth(root, *concurrency, users)
	case "read":
		handler = newReadGateway(root, users)
	default:
		log.Fatalf("unsupported mode %q (expected ingest or read)", *mode)
	}

	server := http.Server{
		Addr:              net.JoinHostPort("127.0.0.1", strconv.Itoa(*port)),
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      120 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	log.Fatal(server.ListenAndServe())
}

// Keep using the opened filesystem after startup. If the mount disconnects,
// operations fail on that filesystem instead of falling through to the root disk.
func requireFuse(root *os.Root) error {
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	var stat syscall.Statfs_t
	if err := syscall.Fstatfs(int(dir.Fd()), &stat); err != nil {
		return err
	}
	const fuseSuperMagic = 0x65735546
	if stat.Type != fuseSuperMagic {
		return &os.PathError{Op: "require FUSE", Path: root.Name(), Err: syscall.ENODEV}
	}
	return nil
}
