package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/protobuf/proto"

	pb "warwickcodingsociety.com/producer/models/stockfeed"
)

var (
	msgCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "stock_messages_total",
			Help: "Total number of stock messages consumed",
		},
		[]string{"ticker"},
	)

	lastPrice = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "stock_last_price",
			Help: "Last observed stock price (in units, not cents)",
		},
		[]string{"ticker"},
	)
)

func init() {
	prometheus.MustRegister(msgCounter, lastPrice)
}

func main() {
	// ---- Flags ----
	broker := flag.String("broker", "my-cluster-kafka-bootstrap:9092", "Kafka bootstrap broker, e.g. host:9092")
	groupID := flag.String("group", "stock-consumers", "Kafka consumer group ID")
	topicsFlag := flag.String("topics", "STK_ONE,STK_TWO", "Comma-separated list of topics to consume")
	metricsAddr := flag.String("metrics-addr", ":8080", "Address to expose Prometheus metrics on (host:port)")
	flag.Parse()

	topics := strings.Split(*topicsFlag, ",")
	for i := range topics {
		topics[i] = strings.TrimSpace(topics[i])
	}

	log.Printf("🚀 Starting Kafka consumer")
	log.Printf("   -> Broker:  %s", *broker)
	log.Printf("   -> Group:   %s", *groupID)
	log.Printf("   -> Topics:  %v", topics)
	log.Printf("   -> Metrics: %s/metrics", *metricsAddr)

	// ---- Create Kafka consumer ----
	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":   *broker,
		"group.id":            *groupID,
		"auto.offset.reset":   "latest",
		"enable.auto.commit":  true,
		"enable.partition.eof": false,
	})
	if err != nil {
		log.Fatalf("Failed to create consumer: %v", err)
	}
	defer c.Close()

	if err := c.SubscribeTopics(topics, nil); err != nil {
		log.Fatalf("Failed to subscribe to topics %v: %v", topics, err)
	}

	// ---- Start metrics HTTP server ----
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.Handler())
		server := &http.Server{
			Addr:              *metricsAddr,
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		}
		log.Printf("📈 Prometheus metrics serving on %s/metrics", *metricsAddr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Metrics HTTP server error: %v", err)
		}
	}()

	// ---- Handle shutdown ----
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// ---- Consume loop ----
	for {
		select {
		case <-ctx.Done():
			log.Println("🛑 Shutting down consumer")
			return
		default:
			ev := c.Poll(100)
			if ev == nil {
				continue
			}

			switch e := ev.(type) {
			case *kafka.Message:
				handleMessage(e)
			case kafka.Error:
				log.Printf("⚠️ Kafka error: %v", e)
			default:
				// ignore other event types
			}
		}
	}
}

func handleMessage(msg *kafka.Message) {
	topic := ""
	if msg.TopicPartition.Topic != nil {
		topic = *msg.TopicPartition.Topic
	}

	var update pb.StockUpdate
	if err := proto.Unmarshal(msg.Value, &update); err != nil {
		log.Printf("Failed to unmarshal protobuf from topic %s: %v", topic, err)
		return
	}

	price := float64(update.Price) / 100.0 // convert cents -> units

	msgCounter.WithLabelValues(topic).Inc()
	lastPrice.WithLabelValues(topic).Set(price)

	log.Printf("✅ Consumed message from %s: price=%.2f, timestamp=%d",
		topic, price, update.Timestamp)
}

