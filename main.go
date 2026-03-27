package main

import (
	"database/sql"
	"io"
	"log"
	"net"
	"sync"
	"time"

	_ "github.com/lib/pq"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb" //либа для времени
	pb "mychat/gen"
)

type server struct {
	pb.UnimplementedChatServiceServer
	mu      sync.RWMutex
	clients map[string]pb.ChatService_ChatStreamServer
	db      *sql.DB
}

func (s *server) ChatStream(stream pb.ChatService_ChatStreamServer) error {
	//авторизация
	firstMsg, err := stream.Recv()
	if err == io.EOF {
    return nil 
	}
	if err != nil {
		return err
	}
	
	user := firstMsg.User
	s.mu.Lock()
	s.clients[user] = stream
	s.mu.Unlock()

	log.Printf("[%s] подключился", user)

	//отображаю последние 50 сообщений
	rows, err := s.db.Query("SELECT username, content, created_at FROM messages ORDER BY id DESC LIMIT 50")
	if err == nil {
		defer rows.Close()
		var history []pb.Message
		for rows.Next() {
			var u, c string
			var t time.Time
			if err := rows.Scan(&u, &c, &t); err == nil {
				history = append([]pb.Message{{
					User:      u,
					Text:      c,
					CreatedAt: timestamppb.New(t), // просто время в гугл время
				}}, history...)
			}
		}
		for _, m := range history {
			stream.Send(&m)
		}
	}

	defer func() {
		s.mu.Lock()
		delete(s.clients, user)
		s.mu.Unlock()
		log.Printf("[%s] отключился(ась)", user)
	}()

	// передаю сообщения
	for {
		msg, err := stream.Recv()
		if err != nil { return err }

		msg.CreatedAt = timestamppb.Now()

		// сохраняю в БД
		_, _ = s.db.Exec("INSERT INTO messages (username, content, to_user, created_at) VALUES ($1, $2, $3, $4)", 
			msg.User, msg.Text, msg.ToUser, msg.CreatedAt.AsTime())

		s.mu.RLock()
		if msg.ToUser != "" {
			// ЛС
			target, ok := s.clients[msg.ToUser]
			if ok {
				target.Send(msg)
			} else {
				stream.Send(&pb.Message{User: "System", Text: "User is offline"})
			}
		} else {
			// ОБЩЕЕ СООБЩЕНИЕ
			for name, clientStream := range s.clients {
				if name != user {
					clientStream.Send(msg)
				}
			}
		}
		s.mu.RUnlock()
	}
}

func main() {
	connStr := "user=postgres password=y dbname=mychat sslmode=disable"
	db, err := sql.Open("postgres", connStr)
	if err != nil || db.Ping() != nil {
		log.Fatalf("Критическая ошибка: БД недоступна")
	}

	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Порт занят: %v", err)
	}

	s := grpc.NewServer()
	srv := &server{
		clients: make(map[string]pb.ChatService_ChatStreamServer),
		db:      db,
	}
	
	pb.RegisterChatServiceServer(s, srv)
	
	log.Println("gRPC Server на :50051")
	if err := s.Serve(lis); err != nil {
		log.Fatalf("Ошибка: %v", err)
	}
}
//чтобы обновить структуру сообщения: protoc --go_out=. --go-grpc_out=. chat.proto
//запуск: go run .\main.go
