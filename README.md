## NATS Jetstream with DLQ

Guide - https://www.synadia.com/blog/building-a-job-queue-with-nats-io-and-go

### Run Code
```
go run *.go orders.new orders_stream "orders.*" orders_unprocessed
```