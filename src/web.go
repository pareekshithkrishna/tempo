package main

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"kungfuchess/src/tempo"
	chess "github.com/corentings/chess/v2"
	"html/template"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

//go:embed static/index.html
var indexHTML string

func main() {
	if err := serveWeb(); err != nil {
		log.Fatal(err)
	}
}

type browserPlayer struct {
	tempo.Session
	color    string
	mu       sync.Mutex
	changed  chan struct{}
	revision uint64
	message  string
	closed   bool
}

func (p *browserPlayer) notify() {
	p.revision++
	close(p.changed)
	p.changed = make(chan struct{})
}

func (p *browserPlayer) watch() {
	for event := range p.Events() {
		p.mu.Lock()
		if event.Type == tempo.EventReject && event.Err != nil {
			p.message = event.Err.Error()
		}
		p.notify()
		p.mu.Unlock()
	}
	p.mu.Lock()
	p.closed = true
	p.notify()
	p.mu.Unlock()
}

func awaitRegistration(ctx context.Context, session tempo.Session, id tempo.ClientID) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case event, ok := <-session.Events():
			if !ok {
				return errors.New("session closed")
			}
			if event.CommandID == (tempo.CommandID{ClientID: id, Sequence: 1}) {
				switch event.Type {
				case tempo.EventCommit:
					return nil
				case tempo.EventReject:
					return event.Err
				}
			}
		}
	}
}

type squareView struct {
	Name, Piece, Ghost  string
	Dark, Own, Selected bool
}

type boardView struct {
	Squares                          []squareView
	Room                             tempo.SessionID
	Color, Selected, Message, Winner string
	Revision                         uint64
}

// Call with the player lock held when rendering a live session.
func boardFor(player *browserPlayer, selected string) (boardView, error) {
	state := NewChessStateMachine()
	prediction := state
	view := boardView{}
	if player != nil {
		if err := state.Restore(player.CommittedView()); err != nil {
			return view, err
		}
		prediction = NewChessStateMachine()
		if err := prediction.Restore(player.View()); err != nil {
			return view, err
		}
		view.Room, view.Color = player.ID(), player.color
		view.Revision, view.Message = player.revision, player.message
		if over, winner := state.gameOver(); over {
			view.Winner = winner.Name()
		}
		if from, err := parseChessSquare(selected); err == nil && prediction.board.Piece(from).Color().Name() == player.color {
			view.Selected = selected
		}
	}
	for rank := 7; rank >= 0; rank-- {
		for file := 0; file < 8; file++ {
			sq := chess.NewSquare(chess.File(file), chess.Rank(rank))
			piece, predicted := state.board.Piece(sq), prediction.board.Piece(sq)
			cell := squareView{Name: sq.String(), Dark: (rank+file)%2 == 0, Selected: sq.String() == view.Selected, Own: predicted.Color().Name() == view.Color}
			if piece != chess.NoPiece {
				cell.Piece = piece.String()
			}
			if predicted != piece && predicted != chess.NoPiece {
				cell.Ghost = predicted.String()
			}
			view.Squares = append(view.Squares, cell)
		}
	}
	return view, nil
}

func serveWeb() error {
	var whiteDelay time.Duration
	if raw := os.Getenv("CHESS_DEMO_DELAY"); raw != "" {
		delay, err := time.ParseDuration(raw)
		if err != nil || delay < 0 {
			return fmt.Errorf("CHESS_DEMO_DELAY must be a nonnegative duration such as 3s")
		}
		whiteDelay = delay
	}
	page, err := template.New("index").Parse(indexHTML)
	if err != nil {
		return err
	}
	dir := os.Getenv("CHESS_WAL_DIR")
	if dir == "" {
		dir = "data/my-game"
	}
	server, err := startServer(tempo.ServerConfig{ListenAddr: "127.0.0.1:0", WALDir: dir, CheckpointEvery: 1000})
	if err != nil {
		return err
	}
	defer server.Close()
	var players sync.Map // Browser cookie token -> *browserPlayer
	defer players.Range(func(_, value any) bool {
		value.(*browserPlayer).Leave()
		return true
	})
	currentPlayer := func(r *http.Request) *browserPlayer {
		cookie, err := r.Cookie("chess_player")
		if err == nil {
			if player, ok := players.Load(cookie.Value); ok {
				return player.(*browserPlayer)
			}
		}
		return nil
	}
	mux := http.NewServeMux()
	render := func(w http.ResponseWriter, r *http.Request, selected, message string, status int) {
		player := currentPlayer(r)
		if player != nil {
			player.mu.Lock()
			defer player.mu.Unlock()
		}
		view, err := boardFor(player, selected)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		if message != "" {
			view.Message = message
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(status)
		page.Execute(w, view)
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		render(w, r, r.URL.Query().Get("from"), "", http.StatusOK)
	})
	mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) {
		p := currentPlayer(r)
		if p == nil {
			http.Error(w, "Join a game first", 401)
			return
		}
		flush, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "Streaming unavailable", 500)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-store")
		for {
			p.mu.Lock()
			if p.closed {
				p.mu.Unlock()
				fmt.Fprint(w, "event: leave\ndata: {}\n\n")
				flush.Flush()
				return
			}
			view, err := boardFor(p, "")
			changed := p.changed
			p.mu.Unlock()
			if err != nil {
				return
			}
			data, err := json.Marshal(view)
			if err != nil {
				return
			}
			if _, err = fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
				return
			}
			flush.Flush()
			select {
			case <-r.Context().Done():
				return
			case <-changed:
			}
		}
	})
	mux.HandleFunc("/leave", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			http.Error(w, "Use POST", http.StatusMethodNotAllowed)
			return
		}
		if cookie, err := r.Cookie("chess_player"); err == nil {
			if value, ok := players.LoadAndDelete(cookie.Value); ok {
				if err := value.(*browserPlayer).Leave(); err != nil {
					log.Printf("leave game: %v", err)
				}
			}
		}
		http.SetCookie(w, &http.Cookie{
			Name: "chess_player", Value: "", Path: "/", MaxAge: -1,
			HttpOnly: true, SameSite: http.SameSiteStrictMode,
		})
		http.Redirect(w, r, "/", http.StatusSeeOther)
	})
	mux.HandleFunc("/disconnect", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			http.Error(w, "Use POST", http.StatusMethodNotAllowed)
			return
		}
		player := currentPlayer(r)
		if player == nil {
			http.Error(w, "Join a game first", http.StatusUnauthorized)
			return
		}
		log.Printf("demo: %s in room %d requested a connection drop", player.color, player.ID())
		if err := player.Disconnect(); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		http.Redirect(w, r, "/", http.StatusSeeOther)
	})
	mux.HandleFunc("/reconnect", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			http.Error(w, "Use POST", http.StatusMethodNotAllowed)
			return
		}
		player := currentPlayer(r)
		if player == nil {
			http.Error(w, "Join a game first", http.StatusUnauthorized)
			return
		}
		// Keep the event watcher running while synchronization completes.
		err := player.Reconnect()
		player.mu.Lock()
		if err != nil {
			player.message = "Reconnect failed. Try again when the server is available."
		} else {
			player.message = "Reconnected. Board synchronized with the server."
		}
		player.notify()
		player.mu.Unlock()
		if err != nil {
			log.Printf("reconnect room %d: %v", player.ID(), err)
			render(w, r, "", "", http.StatusServiceUnavailable)
			return
		}
		http.Redirect(w, r, "/", http.StatusSeeOther)
	})
	mux.HandleFunc("/moves", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			http.Error(w, "Use POST", http.StatusMethodNotAllowed)
			return
		}
		player := currentPlayer(r)
		if player == nil {
			http.Error(w, "Join a game first", http.StatusUnauthorized)
			return
		}
		player.mu.Lock()
		defer player.mu.Unlock()
		command, err := json.Marshal(ChessCommand{Type: "move", From: r.PostFormValue("from"), To: r.PostFormValue("to")})
		if err != nil {
			http.Error(w, "Cannot encode move", http.StatusInternalServerError)
			return
		}
		_, err = player.Submit(command)
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		player.message = ""
		player.notify()
		if r.Header.Get("Accept") == "application/json" {
			view, err := boardFor(player, "")
			if err != nil {
				http.Error(w, err.Error(), 500)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(view)
			return
		}
		http.Redirect(w, r, "/", http.StatusSeeOther)
	})
	enterGame := func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			http.Error(w, "Use POST to create a game", http.StatusMethodNotAllowed)
			return
		}
		if currentPlayer(r) == nil {
			var secret [32]byte
			if _, err := rand.Read(secret[:]); err != nil {
				http.Error(w, "Cannot create player identity", http.StatusInternalServerError)
				return
			}
			token := hex.EncodeToString(secret[:])
			cfg := tempo.ClientConfig{ServerAddr: server.Addr(), ClientID: tempo.ClientID("player-" + token[:16])}
			var player tempo.Session
			var err error
			color := "White"
			if r.URL.Path == "/games/join" {
				room, parseErr := strconv.ParseUint(r.PostFormValue("room"), 10, 64)
				if parseErr != nil || room == 0 {
					http.Error(w, "Enter a positive room ID", http.StatusBadRequest)
					return
				}
				color = "Black"
				player, err = joinGame(cfg, tempo.SessionID(room))
			} else {
				cfg.SubmissionDelay = whiteDelay
				player, err = createGame(cfg)
			}
			if err != nil {
				http.Error(w, "Cannot open game: "+err.Error(), http.StatusBadRequest)
				return
			}
			if err := awaitRegistration(r.Context(), player, cfg.ClientID); err != nil {
				player.Leave()
				http.Error(w, "Cannot register as "+color+": "+err.Error(), http.StatusConflict)
				return
			}
			browser := &browserPlayer{Session: player, color: color, changed: make(chan struct{})}
			go browser.watch()
			players.Store(token, browser)
			http.SetCookie(w, &http.Cookie{Name: "chess_player", Value: token, Path: "/", HttpOnly: true, SameSite: http.SameSiteStrictMode})
		}
		http.Redirect(w, r, "/", http.StatusSeeOther)
	}
	mux.HandleFunc("/games", enterGame)
	mux.HandleFunc("/games/join", enterGame)
	port := os.Getenv("CHESS_WEB_PORT")
	if port == "" {
		port = "8080"
	}
	// Listen on all IPv4 interfaces so browsers on other computers can join over the LAN.
	listener, err := net.Listen("tcp", net.JoinHostPort("0.0.0.0", port))
	if err != nil {
		return err
	}
	fmt.Println("Open http://localhost:" + port + " on this computer")
	fmt.Println("On another computer, open http://<this-computer-LAN-IP>:" + port)
	return http.Serve(listener, mux)
}
