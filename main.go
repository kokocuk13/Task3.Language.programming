package main

import (
	"crypto/sha3"
	"encoding/binary"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)


type Token struct {
	Data     string
	Hash     []byte
	TTL      int
	SenderID int
}


type Node struct {
	ID        int
	Prev      chan Token
	Next      chan Token
	LogChan   chan string
	StopChan  chan struct{}
	Wg        *sync.WaitGroup
	TotalNodes int 
}


func calculateHash(id int) []byte {
	hash := sha256.New()
	idBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(idBytes, uint64(id))
	hash.Write(idBytes)
	return hash.Sum(nil)
}


func generateMessage() string {
	messages := []string{
		"Привет от узла",
		"Тестовое сообщение",
		"Данные для обработки",
		"Запрос на выполнение",
		"Результат вычислений",
		"Случайные данные",
		"Информационное сообщение",
		"Системное уведомление",
	}
	return messages[rand.Intn(len(messages))]
}


func (n *Node) run() {
	defer n.Wg.Done()

	
	myHash := calculateHash(n.ID)

	n.LogChan <- fmt.Sprintf("[Узел %d] запущен", n.ID)

	for {
		select {
		case <-n.StopChan:
			n.LogChan <- fmt.Sprintf("[Узел %d] остановлен", n.ID)
			return

		case token := <-n.Prev:
			
			n.LogChan <- fmt.Sprintf("[Узел %d] получил токен от Узла %d (TTL=%d): '%s'",
				n.ID, token.SenderID, token.TTL, token.Data)

			
			if compareHashes(token.Hash, myHash) {
				n.LogChan <- fmt.Sprintf("[Узел %d] ПОЛУЧИЛ СООБЩЕНИЕ: '%s' (от Узла %d)",
					n.ID, token.Data, token.SenderID)

				
				n.generateAndSendNewToken()
			} else {
				
				token.TTL--

				if token.TTL <= 0 {
					n.LogChan <- fmt.Sprintf("[Узел %d] TTL истёк, сообщение удалено: '%s'",
						n.ID, token.Data)

					
					n.generateAndSendNewToken()
				} else {
					
					token.SenderID = n.ID
					nextNodeID := n.ID % n.TotalNodes + 1
					n.LogChan <- fmt.Sprintf("[Узел %d] передаёт Узлу %d (TTL=%d)",
						n.ID, nextNodeID, token.TTL)

					
					time.Sleep(time.Duration(rand.Intn(500)+100) * time.Millisecond)

					n.Next <- token
				}
			}
		}
	}
}


func (n *Node) generateAndSendNewToken() {
	
	time.Sleep(time.Duration(rand.Intn(300)+50) * time.Millisecond)

	
	receiverID := n.ID
	for receiverID == n.ID {
		receiverID = rand.Intn(n.TotalNodes) + 1
	}

	
	ttl := rand.Intn(n.TotalNodes) + n.TotalNodes/2
	if ttl < 2 {
		ttl = 2 
	}

	
	newToken := Token{
		Data:     generateMessage(),
		Hash:     calculateHash(receiverID),
		TTL:      ttl,
		SenderID: n.ID,
	}

	n.LogChan <- fmt.Sprintf("[Узел %d] сгенерировал новое сообщение для Узла %d: '%s' (TTL=%d)",
		n.ID, receiverID, newToken.Data, newToken.TTL)

	
	time.Sleep(time.Duration(rand.Intn(200)+50) * time.Millisecond)

	n.Next <- newToken
}


func compareHashes(hash1, hash2 []byte) bool {
	if len(hash1) != len(hash2) {
		return false
	}
	for i := 0; i < len(hash1); i++ {
		if hash1[i] != hash2[i] {
			return false
		}
	}
	return true
}

func main() {
	
	var nodeCount int
	flag.IntVar(&nodeCount, "nodes", 5, "Количество узлов в кольце")
	flag.Parse()

	if nodeCount < 2 {
		log.Fatal("Количество узлов должно быть не менее 2")
	}

	fmt.Printf("Запуск эмуляции TokenRing с %d узлами\n", nodeCount)
	
	rand.New(rand.NewSource(time.Now().UnixNano()))

	// Создаем каналы для узлов
	channels := make([]chan Token, nodeCount+1) 
	for i := 1; i <= nodeCount; i++ {
		channels[i] = make(chan Token, 1) 
	}

	
	logChan := make(chan string, 100)

	
	stopChan := make(chan struct{})

	
	var wg sync.WaitGroup

	// Создаем и запускаем узлы
	nodes := make([]*Node, nodeCount+1)
	for i := 1; i <= nodeCount; i++ {
		prevChan := channels[i]
		nextChan := channels[i%nodeCount+1]

		node := &Node{
			ID:        i,
			Prev:      prevChan,
			Next:      nextChan,
			LogChan:   logChan,
			StopChan:  stopChan,
			Wg:        &wg,
			TotalNodes: nodeCount, 
		}
		nodes[i] = node

		wg.Add(1)
		go node.run()
	}

	
	go func() {
		for msg := range logChan {
			fmt.Println(msg)
		}
	}()

	
	time.Sleep(1 * time.Second)

	// Отправляем первое сообщение от основного потока к узлу 1
	firstReceiver := rand.Intn(nodeCount) + 1
	firstToken := Token{
		Data:     "Первый токен от основного потока",
		Hash:     calculateHash(firstReceiver),
		TTL:      nodeCount * 2,
		SenderID: 0, // 0 = основной поток
	}

	logChan <- fmt.Sprintf("\nОтправляю первое сообщение Узлу %d: '%s' (TTL=%d)",
		firstReceiver, firstToken.Data, firstToken.TTL)

	channels[1] <- firstToken

	// Обработка сигналов для graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	
	autoStopTimer := time.After(30 * time.Second)

	
	select {
	case <-sigChan:
		fmt.Println("\nПолучен сигнал завершения...")
	case <-autoStopTimer:
		fmt.Println("\nВремя работы истекло, завершаем эмуляцию...")
	}

	
	close(stopChan)

	
	timeout := time.After(3 * time.Second)

	
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		fmt.Println("Все узлы корректно завершили работу")
	case <-timeout:
		fmt.Println("Таймаут ожидания завершения узлов")
	}

	// Закрываем каналы
	close(logChan)
	for i := 1; i <= nodeCount; i++ {
		close(channels[i])
	}


	fmt.Println("Эмуляция TokenRing завершена")
}
