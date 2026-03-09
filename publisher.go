package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func publisher(subjectName string) {
	nc, err := nats.Connect(nats.DefaultURL)

	if err != nil {
		log.Fatalf("Error connecting NATS publisher: %v", err)
	}

	defer nc.Close()

	js, err := jetstream.New(nc)

	if err != nil {
		log.Fatal(err)
	}

	for i := range 20 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_, err := js.Publish(ctx, subjectName, fmt.Appendf([]byte("orders-"), "%d", i))

		if err != nil {
			log.Println(err)
		}

		log.Println("published order no: ", i)
		time.Sleep(1 * time.Second)
	}
}
