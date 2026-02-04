package main

import (
	"fmt"
	"log"
	"net"
	"time"
	"unicode/utf8"
)

const (
	PORT          = "6969"
	message_limit = 1.0
	BanLimit      = 10 * 60.0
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
	conn        net.Conn
	LastMessage time.Time
	StrikeCount int
}

// TODO: ADD a rate Limiter to the client connection
func server(message chan Message) {
	clients := map[string]*Client{}
	bannedMfs := map[string]time.Time{}
	for {
		msg := <-message
		switch msg.Type {
		case ClientConnected:
			fmt.Println(bannedMfs)
			addr := msg.Conn.RemoteAddr().(*net.TCPAddr)
			bannedAt, banned := bannedMfs[addr.IP.String()]
			if banned {
				if time.Now().Sub(bannedAt).Seconds() >= BanLimit {
					delete(bannedMfs, addr.IP.String())
					banned = false
				}
			}

			if !banned {
				log.Printf("Client %s Connected", msg.Conn.RemoteAddr())
				clients[msg.Conn.RemoteAddr().String()] = &Client{
					conn:        msg.Conn,
					LastMessage: time.Now(),
				}
			} else {
				msg.Conn.Write([]byte(fmt.Sprintf("You are banned MF: %f secs left\n", BanLimit-time.Now().Sub(bannedAt).Seconds())))
				msg.Conn.Close()
			}

		case ClientDisconnected:
			addr := msg.Conn.RemoteAddr().(*net.TCPAddr)
			log.Printf("Client %s Disconnected", msg.Conn.RemoteAddr())
			delete(clients, addr.String())
		case NewMessage:
			authorAddr := msg.Conn.RemoteAddr().(*net.TCPAddr)
			now := time.Now()
			author := clients[authorAddr.String()]
			if author != nil {
				if now.Sub(author.LastMessage).Seconds() >= message_limit {
					if utf8.ValidString(msg.Text) {
						author.LastMessage = now
						author.StrikeCount = 0
						log.Printf("Client %s sent message %s", msg.Conn.RemoteAddr(), msg.Text)
						for _, client := range clients {
							if client.conn.RemoteAddr().String() != authorAddr.String() {
								_, err := client.conn.Write([]byte(msg.Text))
								if err != nil {
									//TODO: remove the connection from the list
									fmt.Printf("Could not send data to %s because %s", client.conn.RemoteAddr(), err)
								}
							}
						}
					} else {
						author.StrikeCount += 1
						if author.StrikeCount >= 10 {
							bannedMfs[authorAddr.IP.String()] = now
							author.conn.Write([]byte("You are banned MF\n"))
							author.conn.Close()
						}
					}
				} else {
					author.StrikeCount += 1
					if author.StrikeCount >= 10 {
						bannedMfs[authorAddr.IP.String()] = now
						author.conn.Write([]byte("You are banned MF\n"))
						author.conn.Close()
					}
				}
			} else {
				msg.Conn.Close() //Just in case someone sent a message just before they were banned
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
		text := string(buffer[0:n])

		messages <- Message{
			Type: NewMessage,
			Text: text,
			Conn: conn,
		}
	}
}

// Address to bind to -> Resolve address -> listen to connections on that address ->
// Accept connections -> handle connections
func main() {
	ln, err := net.Listen("tcp", ":"+PORT)
	if err != nil {
		log.Fatalf("Could not connect to epic port %s", PORT)
	}

	log.Printf("Listening to TCP connections on port %s....", PORT)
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
