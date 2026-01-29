package main

import (
	"fmt"
	"log"
	"net"
)

type messageType int

const (
	ClientConnected messageType = iota + 1 //iota basically makes the values int the enums numeric like 1, 2, 3 etc
	ClientDisconnected
	NewMessage
)

type Message struct {
	Type messageType
	Conn net.Conn
	Text string
}

type Client struct {
	conn     net.Conn
	outgoing chan string
}

func server(message chan Message) {
	conns := map[string]net.Conn{}
	for {
		msg := <-message
		switch msg.Type {
		case ClientConnected:
			log.Printf("Client %s Connected", msg.Conn.RemoteAddr())
			conns[msg.Conn.RemoteAddr().String()] = msg.Conn
		case ClientDisconnected:
			log.Printf("Client %s Disconnected", msg.Conn.RemoteAddr())
			delete(conns, msg.Conn.RemoteAddr().String())
		case NewMessage:
			log.Printf("Client %s sent message %s", msg.Conn.RemoteAddr(), msg.Text)
			for _, Conn := range conns {
				if Conn.RemoteAddr().String() != msg.Conn.RemoteAddr().String() {
					_, err := Conn.Write([]byte(msg.Text))
					if err != nil {
						//TODO: remove the connection from the list
						fmt.Printf("Could not send data to %s because %s", Conn.RemoteAddr(), err)
					}
				}
			}
		}
	}
}
func client(conn net.Conn, messages chan Message) {
	buffer := make([]byte, 512)
	for {
		n, err := conn.Read([]byte(buffer))
		if err != nil {
			log.Printf("Could not read from %s", conn.RemoteAddr())
			conn.Close()
			messages <- Message{
				Type: ClientDisconnected,
				Text: string(buffer[0:n]),
				Conn: conn,
			}
			return
		}
		messages <- Message{
			Type: NewMessage,
			Text: string(buffer[0:n]),
			Conn: conn,
		}
	}
}

// Address to bind to -> Resolve address -> listen to connections on that address ->
// Accept connections -> handle connections
func main() {
	const Port = "6969"

	ln, err := net.Listen("tcp", ":"+Port)
	if err != nil {
		log.Fatalf("Could not connect to epic port %s", Port)
	}

	log.Printf("Listening to TCP connections on port %s....", Port)
	messages := make(chan Message)
	go server(messages)

	for {
		//Accept incoming TCP connections
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("Error listening to connections")
		}
		log.Printf("Accepted connection from %s", conn.RemoteAddr())

		messages <- Message{
			Type: ClientConnected,
			Conn: conn,
		}
		go client(conn, messages)
	}
}
