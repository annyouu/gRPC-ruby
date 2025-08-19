package main

import (
	"log"
	"net"
	"sync"

	"github.com/google/uuid"
	pb "server/chatpb/chat" // 生成されたprotoパッケージ

	"google.golang.org/grpc"
)

type chatServer struct {
	pb.UnimplementedChatServiceServer
	mu sync.Mutex
	clients map[string]pb.ChatService_ChatStreamServer
}

func newServer() *chatServer {
	return &chatServer{
		clients: make(map[string]pb.ChatService_ChatStreamServer),
	}
}

func (s *chatServer) ChatStream(stream pb.ChatService_ChatStreamServer) error {
	// 接続管理・双方向通信の処理を入れる
	
	// クライアント接続ごとにユニークなIDを生成する
	userID := uuid.NewString()

	// クライアント追加
	s.mu.Lock()
	s.clients[userID] = stream
	s.mu.Unlock()

	log.Println("Client connected:", userID)

	// 切断時の処理
	defer func() {
		s.mu.Lock()
		delete(s.clients, userID)
		s.mu.Unlock()
		log.Println("Client disconnected:", userID)
	}()

	for {
		// メッセージ受信
		msg, err := stream.Recv()
		if err != nil {
			log.Printf("Receive error from %s: %v", userID, err)
			return err
		}
		log.Printf("[%s] %s", msg.UserId, msg.Message)

		// 受信メッセージを全クライアントに送信（自分以外）
		s.mu.Lock()
		for id, client := range s.clients {
			if id != userID {
				if err := client.Send(msg); err != nil {
					log.Printf("Send error to %s: %v", id, err)
				}
			}
		}
		s.mu.Unlock()
	}
}

func main() {
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterChatServiceServer(grpcServer, newServer())

	log.Println("Server started at :50051")

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}