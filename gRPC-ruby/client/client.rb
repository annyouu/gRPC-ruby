require 'grpc'
require_relative 'chat_pb'
require_relative 'chat_services_pb'

def run_client
  stub = Chat::ChatService::Stub.new('localhost:50051', :this_channel_is_insecure)

  # ユーザーID入力
  print "Enter user ID: "
  user_id = gets.chomp

  # 送信するメッセージを Enumerator で定義
  outgoing = Enumerator.new do |y|
    loop do
      text = gets.chomp
      break if text.empty?
      y << Chat::ChatMessage.new(user_id: user_id, message: text)
    end
  end

  # 双方向ストリーミング RPC 呼び出し
  stub.chat_stream(outgoing).each do |msg|
    puts "[#{msg.user_id}] #{msg.message}"
  end
end

run_client