package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type UnprocessedOrderEvent struct {
	Stream    string `json:"stream"`
	Consumer  string `json:"consumer"`
	StreamSeq int    `json:"stream_seq"`
}

func dlq(sig <-chan os.Signal, dlqStreamName string, originalStreamName string) {
	nc, err := nats.Connect(nats.DefaultURL)

	if err != nil {
		log.Fatalf("Error connecting NATS DLQ: %v", err)
	}

	defer nc.Close()

	js, err := jetstream.New(nc)

	if err != nil {
		log.Fatal(err)
	}

	if err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	originalStream, err := js.Stream(ctx, originalStreamName)

	consumer, err := js.CreateOrUpdateConsumer(ctx, dlqStreamName, jetstream.ConsumerConfig{
		Name:        "unprocessed_order_handler",
		Durable:     "unprocessed_order_handler",
		Description: "handle uprocessed orders",
		BackOff:     []time.Duration{5 * time.Second},
		MaxDeliver:  2,
		AckPolicy:   jetstream.AckExplicitPolicy,
	})

	if err != nil {
		log.Fatal(err)
	}

	c, err := consumer.Consume(func(msg jetstream.Msg) {
		var event UnprocessedOrderEvent

		err = json.Unmarshal(msg.Data(), &event)

		if err != nil {
			log.Fatal(err)
		}

		order, err := originalStream.GetMsg(ctx, uint64(event.StreamSeq))

		if err != nil {
			log.Fatal(err)
		}

		log.Println("reprocessing order", string(order.Data))
		msg.Ack()

	})

	if err != nil {
		log.Fatal(err)
	}

	defer c.Stop()

	<-sig
}
