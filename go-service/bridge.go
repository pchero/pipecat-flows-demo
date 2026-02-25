package main

import (
	"log"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	pb "hamsai_simple/go-service/proto"
)

const (
	sampleRate  uint32 = 16000
	numChannels uint32 = 1
)

func BridgeAudio(session *Session) {
	log.Printf("Starting audio bridge for session %s", session.ID)

	session.BridgeWg.Add(2)

	// Asterisk → Pipecat (raw PCM → protobuf)
	go func() {
		defer session.BridgeWg.Done()
		defer log.Printf("Asterisk→Pipecat bridge exiting session %s", session.ID)
		var packetID uint64
		for {
			if session.Ctx.Err() != nil {
				return
			}

			msgType, data, err := session.AstConn.ReadMessage()
			if err != nil {
				if !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
					log.Printf("Asterisk WS read error session %s: %v", session.ID, err)
				}
				session.Cancel()
				return
			}

			if msgType != websocket.BinaryMessage {
				continue
			}
			if len(data) == 0 {
				continue
			}

			frame := &pb.Frame{
				Frame: &pb.Frame_Audio{
					Audio: &pb.AudioRawFrame{
						Id:          packetID,
						Audio:       data,
						SampleRate:  sampleRate,
						NumChannels: numChannels,
					},
				},
			}

			pbData, err := proto.Marshal(frame)
			if err != nil {
				log.Printf("Protobuf marshal error session %s: %v", session.ID, err)
				continue
			}

			if err := session.PipecatInputConn.WriteMessage(websocket.BinaryMessage, pbData); err != nil {
				log.Printf("Pipecat input WS write error session %s: %v", session.ID, err)
				session.Cancel()
				return
			}
			packetID++
		}
	}()

	// Pipecat → Asterisk (protobuf → raw PCM)
	go func() {
		defer session.BridgeWg.Done()
		defer log.Printf("Pipecat→Asterisk bridge exiting session %s", session.ID)
		for {
			if session.Ctx.Err() != nil {
				return
			}

			msgType, data, err := session.PipecatOutputConn.ReadMessage()
			if err != nil {
				if !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
					log.Printf("Pipecat output WS read error session %s: %v", session.ID, err)
				}
				session.Cancel()
				return
			}

			if msgType != websocket.BinaryMessage {
				continue
			}

			var frame pb.Frame
			if err := proto.Unmarshal(data, &frame); err != nil {
				log.Printf("Protobuf unmarshal error session %s: %v", session.ID, err)
				continue
			}

			audioFrame := frame.GetAudio()
			if audioFrame == nil || len(audioFrame.Audio) == 0 {
				continue
			}

			if err := session.AstConn.WriteMessage(websocket.BinaryMessage, audioFrame.Audio); err != nil {
				log.Printf("Asterisk WS write error session %s: %v", session.ID, err)
				session.Cancel()
				return
			}
		}
	}()
}
