package main

import (
	"os"
	"os/signal"
	"syscall"
)

func main() {
	subjectName := os.Args[1]
	streamName := os.Args[2]
	subjectFilter := os.Args[3]
	dlqStreamName := os.Args[4]

	sig := make(chan os.Signal, 3)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)

	go publisher(subjectName)
	go consumer(sig, streamName, subjectFilter)
	go dlq(sig, dlqStreamName, streamName)

	<-sig
}
