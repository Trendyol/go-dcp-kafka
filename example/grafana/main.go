package main

import (
	"fmt"
	"log"
	"time"

	dcpkafka "github.com/Trendyol/go-dcp-kafka"
	"github.com/Trendyol/go-dcp-kafka/couchbase"
	"github.com/Trendyol/go-dcp-kafka/kafka/message"
	"github.com/couchbase/gocb/v2"
)

func mapper(event couchbase.Event) []message.KafkaMessage {
	if !event.IsMutated {
		return nil
	}
	log.Println("Captured:", string(event.Key))
	return []message.KafkaMessage{
		{
			Key:   event.Key,
			Value: event.Value,
		},
	}
}

func main() {
	stopCh := make(chan struct{})
	go seedCouchbaseBucket(stopCh)

	connector, err := dcpkafka.NewConnectorBuilder("config.yml").
		SetMapper(mapper).
		Build()
	if err != nil {
		close(stopCh)
		panic(err)
	}

	defer func() {
		close(stopCh)
		connector.Close()
	}()
	connector.Start()
}

func seedCouchbaseBucket(stopCh <-chan struct{}) {
	cluster, err := gocb.Connect("couchbase://couchbase", gocb.ClusterOptions{
		Username: "user",
		Password: "password",
	})
	if err != nil {
		log.Println("Failed to connect to Couchbase:", err)
		return
	}
	defer func() { _ = cluster.Close(nil) }()

	bucket := cluster.Bucket("dcp-test")
	if err := bucket.WaitUntilReady(30*time.Second, nil); err != nil {
		log.Println("Couchbase bucket not ready:", err)
		return
	}

	collection := bucket.DefaultCollection()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	counter := 0
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			counter++
			documentID := fmt.Sprintf("doc-%d", counter)
			document := map[string]any{
				"counter": counter,
				"message": "Hello Couchbase",
				"time":    time.Now().Format(time.RFC3339),
			}
			if _, err := collection.Upsert(documentID, document, nil); err != nil {
				log.Println("Error inserting document:", err)
			} else {
				log.Println("Inserted document:", documentID)
			}
		}
	}
}
