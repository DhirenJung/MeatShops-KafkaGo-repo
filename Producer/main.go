package main

import (
	"encoding/json"
	"log"
	"net/http"
	"github.com/IBM/sarama"
)

type Order struct {
	CustomerName string `json:"customer_name"`
	MeatType     string `json:"meat_type"`
}

func main() {
	http.HandleFunc("/order", placeOrder)
	log.Fatal(http.ListenAndServe(":3000", nil))
}
func ConnectProducer(brokers []string) (sarama.SyncProducer, error) {
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 5
	return sarama.NewSyncProducer(brokers, config)
}

func PushOrderToQueue(topic string, message []byte) error {
	brokers := []string{"localhost:9092"}
	producer, err := ConnectProducer(brokers)
	if err != nil {
		return err
	}
	defer producer.Close()
	// create a new message to send to the queue
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Value: sarama.BytesEncoder(message),
	}
	partition, offset, err := producer.SendMessage(msg)
	if err != nil {
		return err
	}
	log.Printf("Message is stored in topic(%s)/partition(%d)/offset(%d)\n", topic, partition, offset)
	return nil

}

func placeOrder(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// here we parse request body into order struct and then we can send this order to the message queue for processing by the consumer.
	order := new(Order)
	err := json.NewDecoder(r.Body).Decode(order)
	if err != nil {
		http.Error(w, "Bad request", http.StatusBadRequest)
		return
	}
	orderInByte, err := json.Marshal(order) // convert order struct to json format and then we can send this json to the message queue.
	if err != nil {
		log.Println("Error marshaling order:", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	//Send bytes to kafka topic
	err = PushOrderToQueue("meat_orders", orderInByte) // here we push the order to the message queue with topic name "meat_orders"
	if err != nil {
		log.Println(err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	//respond back to the user
	response := map[string]interface{}{
		"sucess":  true,
		"message": "orderfor " + order.CustomerName + " has been placed successfully",
	}
	w.Header().Set("Content-Type", "application/json")
	err = json.NewEncoder(w).Encode(response)
	if err != nil {
		log.Println("Error encoding response:", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
}
