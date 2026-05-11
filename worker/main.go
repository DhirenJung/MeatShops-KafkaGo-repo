package main

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/IBM/sarama"
)

func main() {
	topic := "meat_order"
	msgCount := 0
	//create a new consumer and start the consumer

	worker, err := ConnectConsumer([]string{"localhost:9092"})
	if err != nil {
		panic(err)
	}
	consumer, err := worker.ConsumerPartition(topic, 0, sarama.OffsetOldest)
	if err != nil {
		panic(err)
	}

	fmt.Println("consumer started")
	//handle os signal and used to stop the process
	sigchan := make(chan os.Signal)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)
	// Create a go routine to run the consumer /worker
	doneCh := make(chan struct{})
	go func() {
		for {
			select {
			case err := <-consumer.Error():
				fmt.Println(err)
			case msg := <-consumer.Messages():
				msgCount++
				fmt.Printf("Recieved order Count %d: |Topic (%s) |Message (%s) \n", msgCount, msg.Topic, string(msg.Value))
				order := string(msg.Value)
				fmt.Printf("Cutting meat for order: %s\n", order)
			case <-sigchan:
				fmt.Println("Some interrupt is detected, stopping the worker")
				doneCh <- struct{}{}
				return
			}
		}
	}()
	<-doneCh
	fmt.Println("processed total of %d orders", msgCount)
	// close the consumer connection
	if err != worker.Close() {
		panic(err)
	}

}
func ConnectConsumer(brokers []string) (sarama.Consumer, error) {
	config := sarama.NewConfig()
	config.Consumer.Return.Error = true

	return sarama.NewConsumer(brokers, config)
}
