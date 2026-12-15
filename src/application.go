package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"kungfuchess/src/tempo"
	chess "github.com/corentings/chess/v2"
)

const moveCooldownMillis int64 = 2000

// ChessStateMachine holds one game's application state.
type ChessStateMachine struct {
	board     *chess.Board
	players   [2]tempo.ClientID
	cooldowns map[chess.Square]int64
}

// NewChessStateMachine creates an independent initial state for a room or client.
func NewChessStateMachine() *ChessStateMachine {
	return &ChessStateMachine{
		board:     chess.NewGame().Position().Board(),
		cooldowns: make(map[chess.Square]int64),
	}
}

var _ tempo.StateMachine = (*ChessStateMachine)(nil)

// ChessCommand is the JSON payload submitted to Tempo. Register before moving;
// color is "white" or "black", and from/to use algebraic squares such as "e2".
// The acting player always comes from Meta.ClientID, never from the payload.
type ChessCommand struct {
	Type  string `json:"type"`
	Color string `json:"color,omitempty"`
	From  string `json:"from,omitempty"`
	To    string `json:"to,omitempty"`
}

func (sm *ChessStateMachine) Apply(cmd tempo.Command, meta tempo.Meta) (tempo.Result, error) {
	var action ChessCommand
	decoder := json.NewDecoder(bytes.NewReader(cmd))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&action); err != nil {
		return nil, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, errors.New("chess: expected one JSON command")
	}
	if meta.ClientID == "" {
		return nil, errors.New("chess: missing client identity")
	}

	switch action.Type {
	case "register":
		if action.From != "" || action.To != "" {
			return nil, errors.New("chess: registration cannot include a move")
		}
		var seat int
		switch action.Color {
		case "white":
			seat = 0
		case "black":
			seat = 1
		default:
			return nil, errors.New("chess: color must be white or black")
		}
		if sm.players[1-seat] == meta.ClientID {
			return nil, errors.New("chess: player already owns the other color")
		}
		if sm.players[seat] != "" && sm.players[seat] != meta.ClientID {
			return nil, errors.New("chess: color already taken")
		}
		// Encoding succeeds before mutation. Re-registering the same seat is safe.
		result, err := json.Marshal(action)
		if err != nil {
			return nil, err
		}
		sm.players[seat] = meta.ClientID
		return result, nil
	case "move":
		if action.Color != "" {
			return nil, errors.New("chess: move color is determined by registration")
		}
		from, err := parseChessSquare(action.From)
		if err != nil {
			return nil, err
		}
		to, err := parseChessSquare(action.To)
		if err != nil {
			return nil, err
		}
		if from == to {
			return nil, errors.New("chess: source and destination must differ")
		}
		if sm.board == nil {
			return nil, errors.New("chess: board is not initialized")
		}
		if over, _ := sm.gameOver(); over {
			return nil, errors.New("chess: game is over")
		}
		piece := sm.board.Piece(from)
		if piece == chess.NoPiece {
			return nil, errors.New("chess: source square is empty")
		}
		seat := 0
		if piece.Color() == chess.Black {
			seat = 1
		}
		if sm.players[seat] != meta.ClientID {
			return nil, errors.New("chess: player does not own the piece")
		}
		if target := sm.board.Piece(to); target != chess.NoPiece && target.Color() == piece.Color() {
			return nil, errors.New("chess: destination contains a friendly piece")
		}
		if meta.UnixMillis < 0 {
			return nil, errors.New("chess: invalid move timestamp")
		}
		if meta.UnixMillis < sm.cooldowns[from] {
			return nil, errors.New("chess: piece is cooling down")
		}
		if err := sm.validateMovement(from, to); err != nil {
			return nil, err
		}
		// Build a new board so failures leave the current state unchanged.
		pieces := sm.board.SquareMap()
		delete(pieces, from)
		// Pawns automatically promote to queens on reaching the final rank.
		if piece.Type() == chess.Pawn && (to.Rank() == chess.Rank1 || to.Rank() == chess.Rank8) {
			piece = chess.NewPiece(chess.Queen, piece.Color())
		}
		pieces[to] = piece // Replaces an opposing piece when capturing.
		board := chess.NewBoard(pieces)
		result, err := json.Marshal(action)
		if err != nil {
			return nil, err
		}

		// All validation and construction succeeded; commit the move.
		sm.board = board
		delete(sm.cooldowns, from)
		// Pre-timestamp WAL records replay with zero and had no cooldown.
		if meta.UnixMillis == 0 {
			delete(sm.cooldowns, to)
		} else {
			sm.cooldowns[to] = meta.UnixMillis + moveCooldownMillis
		}
		return result, nil
	default:
		return nil, errors.New("chess: unknown command type")
	}
}

// gameOver returns whether a king is missing and the winning color. Deriving
// the outcome from the board keeps it consistent across snapshots and replay.
// NoColor means no winner (both kings present, or an invalid board with neither).
func (sm *ChessStateMachine) gameOver() (bool, chess.Color) {
	if sm.board == nil {
		return false, chess.NoColor
	}
	whiteKing, blackKing := false, false
	for _, piece := range sm.board.SquareMap() {
		whiteKing = whiteKing || piece == chess.WhiteKing
		blackKing = blackKing || piece == chess.BlackKing
	}
	switch {
	case whiteKing && blackKing:
		return false, chess.NoColor
	case whiteKing:
		return true, chess.White
	case blackKing:
		return true, chess.Black
	default:
		return true, chess.NoColor
	}
}

// validateMovement checks piece movement and intervening squares without
// changing state. Apply checks ownership before calling this helper.
// Cooldown chess allows either side to move without check restrictions.
// Castling and en passant are not supported; promotion belongs in board updates.
func (sm *ChessStateMachine) validateMovement(from, to chess.Square) error {
	if sm.board == nil || from < chess.A1 || from > chess.H8 || to < chess.A1 || to > chess.H8 || from == to {
		return errors.New("chess: invalid movement squares or board")
	}
	piece, target := sm.board.Piece(from), sm.board.Piece(to)
	if piece == chess.NoPiece {
		return errors.New("chess: source square is empty")
	}
	if target != chess.NoPiece && target.Color() == piece.Color() {
		return errors.New("chess: destination contains a friendly piece")
	}
	dx, dy := int(to.File())-int(from.File()), int(to.Rank())-int(from.Rank())
	ax, ay := absChess(dx), absChess(dy)
	valid := false
	switch piece.Type() {
	case chess.Pawn:
		direction, startRank := 1, chess.Rank2
		if piece.Color() == chess.Black {
			direction, startRank = -1, chess.Rank7
		}
		if dx == 0 && target == chess.NoPiece {
			valid = dy == direction || (from.Rank() == startRank && dy == 2*direction)
		} else {
			valid = ax == 1 && dy == direction && target != chess.NoPiece
		}
	case chess.Knight:
		if (ax == 1 && ay == 2) || (ax == 2 && ay == 1) {
			return nil // Knights can jump over occupied squares.
		}
	case chess.Bishop:
		valid = ax == ay
	case chess.Rook:
		valid = dx == 0 || dy == 0
	case chess.Queen:
		valid = dx == 0 || dy == 0 || ax == ay
	case chess.King:
		valid = ax <= 1 && ay <= 1
	}
	if !valid {
		return errors.New("chess: illegal piece movement")
	}

	// Walk toward the destination, excluding both endpoints. This also
	// checks the intermediate square of a pawn's initial two-square move.
	stepX, stepY := 0, 0
	if dx != 0 {
		stepX = dx / ax
	}
	if dy != 0 {
		stepY = dy / ay
	}
	for x, y := int(from.File())+stepX, int(from.Rank())+stepY; x != int(to.File()) || y != int(to.Rank()); x, y = x+stepX, y+stepY {
		square := chess.NewSquare(chess.File(x), chess.Rank(y))
		if sm.board.Piece(square) != chess.NoPiece {
			return errors.New("chess: movement path is blocked")
		}
	}
	return nil
}

func absChess(value int) int {
	if value < 0 {
		return -value
	}
	return value
}

func parseChessSquare(value string) (chess.Square, error) {
	if len(value) != 2 || value[0] < 'a' || value[0] > 'h' || value[1] < '1' || value[1] > '8' {
		return chess.NoSquare, errors.New("chess: square must be between a1 and h8")
	}
	return chess.NewSquare(chess.File(value[0]-'a'), chess.Rank(value[1]-'1')), nil
}

type chessSnapshot struct {
	Pieces    map[chess.Square]chess.Piece `json:"pieces"`
	Players   [2]tempo.ClientID            `json:"players"`
	Cooldowns map[chess.Square]int64       `json:"cooldowns_unix_ms"`
}

func (sm *ChessStateMachine) Snapshot() []byte {
	snapshot, err := json.Marshal(chessSnapshot{
		Pieces:    sm.board.SquareMap(),
		Players:   sm.players,
		Cooldowns: sm.cooldowns,
	})
	if err != nil {
		// These fields contain only JSON-supported types. An encoding error
		// is a programming error; the StateMachine interface cannot return it.
		panic(err)
	}
	return snapshot
}

func (sm *ChessStateMachine) Restore(snapshot []byte) error {
	// Decode into temporary state so invalid snapshots cannot change the game.
	// A slice lets us reject player lists that do not contain exactly two seats.
	var decoded struct {
		LegacyCooldowns map[chess.Square]uint64      `json:"cooldowns"`
		Pieces          map[chess.Square]chess.Piece `json:"pieces"`
		Players         []tempo.ClientID             `json:"players"`
		Cooldowns       map[chess.Square]int64       `json:"cooldowns_unix_ms"`
	}
	decoder := json.NewDecoder(bytes.NewReader(snapshot))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("chess: expected one JSON snapshot")
	}
	// Earlier snapshots used tick counts. The previous application only
	// produced empty cooldown maps; nonempty tick deadlines cannot be converted.
	if decoded.LegacyCooldowns != nil {
		if decoded.Cooldowns != nil || len(decoded.LegacyCooldowns) != 0 {
			return errors.New("chess: incompatible cooldown snapshot")
		}
		decoded.Cooldowns = make(map[chess.Square]int64)
	}
	if decoded.Pieces == nil || decoded.Cooldowns == nil || len(decoded.Players) != 2 {
		return errors.New("chess: snapshot requires pieces, two players, and cooldowns")
	}
	if decoded.Players[0] != "" && decoded.Players[0] == decoded.Players[1] {
		return errors.New("chess: players must have distinct identities")
	}
	for square, piece := range decoded.Pieces {
		if square < chess.A1 || square > chess.H8 || piece < chess.WhiteKing || piece > chess.BlackPawn {
			return errors.New("chess: invalid snapshot square or piece")
		}
	}
	for square, deadline := range decoded.Cooldowns {
		if deadline <= 0 {
			return errors.New("chess: invalid cooldown deadline")
		}
		if _, occupied := decoded.Pieces[square]; !occupied {
			return errors.New("chess: cooldown on an empty square")
		}
	}
	sm.board = chess.NewBoard(decoded.Pieces)
	sm.players = [2]tempo.ClientID{decoded.Players[0], decoded.Players[1]}
	sm.cooldowns = decoded.Cooldowns
	return nil
}

// startServer supplies a factory so each room receives its own state machine.
func startServer(cfg tempo.ServerConfig) (tempo.Sequencer, error) {
	server, err := tempo.StartSequencer(cfg, func() tempo.StateMachine {
		return NewChessStateMachine()
	})
	if err != nil {
		return nil, fmt.Errorf("chess: start server: %w", err)
	}
	return server, nil
}

// createGame creates a room and queues the creator's registration as White.
// The caller shares session.ID() and consumes Events() for the server's verdict.
func createGame(cfg tempo.ClientConfig) (tempo.Session, error) {
	session, err := tempo.Join(cfg, NewChessStateMachine())
	if err != nil {
		return nil, fmt.Errorf("chess: create game: %w", err)
	}
	return registerPlayer(session, "white")
}

// joinGame restores the room's state and queues registration as Black.
// A nil error means registration was queued, not accepted. The caller must
// consume Events(); an occupied Black seat produces an EventReject.
func joinGame(cfg tempo.ClientConfig, room tempo.SessionID) (tempo.Session, error) {
	session, err := tempo.JoinExisting(cfg, NewChessStateMachine(), room)
	if err != nil {
		return nil, fmt.Errorf("chess: join game %d: %w", room, err)
	}
	return registerPlayer(session, "black")
}

// registerPlayer leaves the session if registration cannot be queued.
// Seat assignment goes through Apply so it is logged and replicated by Tempo.
func registerPlayer(session tempo.Session, color string) (tempo.Session, error) {
	command, err := json.Marshal(ChessCommand{Type: "register", Color: color})
	if err == nil {
		_, err = session.Submit(command)
	}
	if err != nil {
		leaveErr := session.Leave()
		return nil, fmt.Errorf("chess: register %s: %w", color, errors.Join(err, leaveErr))
	}
	return session, nil
}
