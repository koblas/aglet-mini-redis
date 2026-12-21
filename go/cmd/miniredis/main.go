// Command miniredis serves the mini-redis command subset on 127.0.0.1.
//
//	miniredis --port 6390 --maxkeys 1000
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	miniredis "github.com/koblas/aglet-mini-redis/go"
)

func main() {
	port := flag.Int("port", 6379, "TCP port on 127.0.0.1")
	maxKeys := flag.Int("maxkeys", 0, "most keys held; past it the least recently used is evicted (0: no limit)")
	flag.Parse()
	if *port < 0 || *port > 65535 {
		fmt.Fprintf(os.Stderr, "bad port '%d'\n", *port)
		os.Exit(2)
	}
	if *maxKeys < 0 {
		fmt.Fprintf(os.Stderr, "bad key limit '%d'\n", *maxKeys)
		os.Exit(2)
	}
	l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", *port))
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("listening on 127.0.0.1:%d", *port)
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-stop
		l.Close()
	}()
	if err := miniredis.NewServer(*maxKeys).Serve(l); err != nil {
		log.Fatal(err)
	}
}
