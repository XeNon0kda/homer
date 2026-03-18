package main

import (
	"fmt"
	"log"
	"time"
	"net/http"
	"database/sql"
	"encoding/json"
	"crypto/rand"
	"encoding/base64"
	"context"
    "os"
    "os/signal"
    "syscall"
	"regexp"
	
	"github.com/gorilla/websocket"
	"golang.org/x/crypto/bcrypt"
	"github.com/lib/pq" 
)

type RequestReg struct{
	Action string `json:"action"`
	Data struct{
		Login string `json:"login"`
		Password string `json:"password"`
		Username string `json:"username"`
	} `json:"data"`
}

type LoginRequest struct{
	Action string `json:"action"`
	Login string `json:"login"`
	Password string `json:"password"`
}

type LoginResponse struct{
	Status string `json:"status"`
	Message string `json:"message"`
	Token string `json:"token,omitempty"`
	UserID int `json:"userid,omitempty"`
	Username string `json:"username,omitempty"`
}

type Response struct{
	Status string `json:"status"`
	Message string `json:"message"`
}

type LogOutRequest struct{
	Action string `json:"action"`
	Token string `json:"token"`
}

type CreateDialogueRequest struct{
	Action string `json:"action"`
	Token string `json:"token"`
	Usernames []string `json:"usernames"`
	Name string `json:"name,omitempty"`
}

type SendMessageRequest struct {
	Action string `json:"action"`
	Token string `json:"token"`
	DialogueID int `json:"dialogue_id"`
	Message string `json:"message"`
}

type GetDialoguesRequest struct{
	Action string `json:"action"`
	Token string `json:"token"`
}

type GetDialoguesResponse struct{
	Status string `json:"status"`
	Message string `json:"message"`
	Dialogues []Dialogue `json:"dialogues,omitempty"`
}

type Dialogue struct {
	Id int `json:"id"`
	Type string `json:"type"`
	Title string `json:"title"`
	LastMessage string `json:"last_message,omitempty"`
	LastMessageTime time.Time  `json:"last_message_time,omitempty"`
	UnreadCount int `json:"unread_count"`
	Participants []User `json:"participants"`
}

type User struct {
	Id int `json:"id"`
	Username string `json:"username"`
}

type GetMessagesRequest struct {
	Action string `json:"action"`
	Token string `json:"token"`
	DialogueID int `json:"dialogue_id"`
	Limit int `json:"limit"`
	Offset int `json:"offset"`
}

type GetMessagesResponse struct{
	Status string `json:"status"`
	Message string `json:"message"`
	Messages []Message `json:"messages,omitempty"`
	TotalCount int `json:"total_count,omitempty"`
	HasMore bool `json:"has_more,omitempty"`
}

type Message struct{
	ID int `json:"id"`
	DialogueID int `json:"dialogue_id"`
	SenderID string `json:"sender_id"`
	SenderUsername string `json:"sender_username"`
	Content string `json:"content"`
	SentAt time.Time `json:"sent_at"`
}

type AddParticipantsRequest struct {
    Action     string `json:"action"`
    Token      string `json:"token"`
    DialogueID int    `json:"dialogue_id"`
    Usernames    []string  `json:"usernames"`
}

type RemoveParticipantRequest struct {
    Action     string `json:"action"`
    Token      string `json:"token"`
    DialogueID int    `json:"dialogue_id"`
    Username 	   string  `json:"username"`
}

type LeaveGroupRequest struct {
    Action     string `json:"action"`
    Token      string `json:"token"`
    DialogueID int    `json:"dialogue_id"`
}

type ChangeGroupNameRequest struct {
    Action     string `json:"action"`
    Token      string `json:"token"`
    DialogueID int    `json:"dialogue_id"`
    Name       string `json:"name"`
}

type BlockUserRequest struct {
    Action   string `json:"action"`
    Token    string `json:"token"`
    Username string `json:"username"` 
}

type GiveAdminRoleRequest struct {
    Action     string `json:"action"`
    Token      string `json:"token"`
    DialogueID int    `json:"dialogue_id"`
    Username   string `json:"username"`
}

var upgrader = websocket.Upgrader{
    CheckOrigin: func(r *http.Request) bool {
        return true //prodaction warning!
    },
}

var db *sql.DB

func main() {
    var err error
    fmt.Println("-----|HOMER|-----")
    log.Println("starting the server...")

    connStr := "host=localhost port=5432 user=postgres password=password dbname=dbname sslmode=disable" // prodaction warning!
    db, err = sql.Open("postgres", connStr)
    if err != nil {
        log.Fatal("failed connection to database")
    }
    defer db.Close()
    log.Println("server connected to database")

    err = db.Ping()
    if err != nil {
        log.Fatal("ping to db failed: ", err)
    }
    log.Println("ping was success")

	http.Handle("/", http.FileServer(http.Dir("./static")))
    http.HandleFunc("/ws", handleWebSocket)

    srv := &http.Server{
        Addr:    ":8081",
        Handler: nil, 
    }

    go func() {
        log.Println("http server is running on :8081")
        if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
            log.Fatalf("listen: %s\n", err)
        }
    }()

    quit := make(chan os.Signal, 1)
    signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
    <-quit 
    log.Println("Shutting down server...")

    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    if err := srv.Shutdown(ctx); err != nil {
        log.Fatal("Server forced to shutdown:", err)
    }

    log.Println("Server exiting")
}

func handleWebSocket(w http.ResponseWriter, r *http.Request){
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil{
		log.Println("websocket was not upgraded in last connection")
		return
	}
	defer conn.Close()
	log.Println("new connection from ", r.RemoteAddr)
	for {
		messageType, message, err := conn.ReadMessage()
		if err != nil{
			log.Println("connection was closed")
			break
		}
		
		response := processRequest(message)
		jsonResponse, err := json.Marshal(response)
		if err != nil{
			log.Println("error json marshal in handleWebSocket")
		}
		
		err = conn.WriteMessage(messageType, jsonResponse)
		if err != nil{
			log.Println("connection was closed")
			break
		}
	}
}

func processRequest(message []byte) interface{}{
	var base struct{
		Action string `json:"action"`
	}
	err := json.Unmarshal(message, &base)
	if err != nil{
		log.Println("received invalid JSON")
		return Response{Status: "error", Message: "invalid JSON"}
	}
	
	switch base.Action{
		case "registration":
			var req RequestReg
			err = json.Unmarshal(message, &req)
			if err != nil{
				log.Println("received invalid reg data")
				return Response{Status: "error", Message: "Invalid reg JSON data"}
			}
			return handleRegistration(req.Data.Login, req.Data.Password, req.Data.Username)
			
		case "login":
			var req LoginRequest
			err = json.Unmarshal(message, &req)
			if err != nil{
				log.Println("received invalid login data")
				return Response{Status: "error", Message: "Invalid login JSON data"}
			}
			return handleLogin(req.Login, req.Password)
			
		case "logout":
			var req LogOutRequest
			err = json.Unmarshal(message, &req)
			if err != nil{
				log.Println("received invalid logout data")
				return Response{Status: "error", Message: "Invalid logout json data"}
			}
			return handleLogOut(req.Token)
			
		case "logoutall":
			var req LogOutRequest
			err = json.Unmarshal(message, &req)
			if err != nil{
				log.Println("received invalid logout data")
				return Response{Status: "error", Message: "Invalid logout json data"}
			}
			return handleLogOutAll(req.Token)
			
		case "create_dialogue":
			var req CreateDialogueRequest
			err = json.Unmarshal(message, &req)
			if err != nil{
				log.Println("received invalid create dialogue json data")
				return Response{Status: "error", Message: "Invalid create dialogue json data"}
			}
			return handleCreateDialogue(req.Token, req.Usernames, req.Name)
			
		case "send_message":
			var req SendMessageRequest
			err = json.Unmarshal(message, &req)
			if err != nil{
				log.Println("received invalid send message json data")
				return Response{Status: "error", Message: "invalid send message json data"}
			}
			return handleSendMessage(req.Token, req.DialogueID, req.Message)
			
		case "get_dialogues":
			var req GetDialoguesRequest
			err = json.Unmarshal (message, &req)
			if err != nil{
				log.Println("received invalid get dialogues json data")
				return Response{Status: "error", Message: "invalid get dialogues json data"}
			}
			return handleGetDialogues(req.Token)
			
		case "get_messages":
			var req GetMessagesRequest
			err = json.Unmarshal (message, &req)
			if err != nil{
				log.Println("received invalid get messages json data")
				return Response{Status: "error", Message: "invalid get messages json data"}
			}
			return handleGetMessages(req.Token, req.DialogueID, req.Limit, req.Offset)
			
		case "add_participants":
			var req AddParticipantsRequest
			err = json.Unmarshal(message, &req)
			if err != nil {
				log.Println("received invalid add participants json data")
				return Response{Status: "error", Message: "Invalid add participants JSON data"}
			}
			return handleAddParticipants(req.Token, req.DialogueID, req.Usernames)
			
		case "remove_participant":
			var req RemoveParticipantRequest
			err = json.Unmarshal(message, &req)
			if err != nil {
				log.Println("received invalid remove participant json data")
				return Response{Status: "error", Message: "Invalid remove participant JSON data"}
			}
			return handleRemoveParticipant(req.Token, req.DialogueID, req.Username)
			
		case "leave_group":
			var req LeaveGroupRequest
			err = json.Unmarshal(message, &req)
			if err != nil {
				log.Println("received invalid leave group json data")
				return Response{Status: "error", Message: "Invalid leave group JSON data"}
			}
			return handleLeaveGroup(req.Token, req.DialogueID)
			
		case "change_group_name":
			var req ChangeGroupNameRequest
			err = json.Unmarshal(message, &req)
			if err != nil {
				log.Println("received invalid change group name json data")
				return Response{Status: "error", Message: "Invalid change group name JSON data"}
			}
			return handleChangeGroupName(req.Token, req.DialogueID, req.Name)
			
		case "block_user":
			var req BlockUserRequest
			err = json.Unmarshal(message, &req)
			if err != nil {
				log.Println("received invalid block user json data")
				return Response{Status: "error", Message: "Invalid block user JSON data"}
			}
			return handleBlockUser(req.Token, req.Username)
			
		case "give_admin_role":
			var req GiveAdminRoleRequest
			err = json.Unmarshal(message, &req)
			if err != nil {
				log.Println("received invalid give admin role json data")
				return Response{Status: "error", Message: "Invalid give admin role JSON data"}
			}
			return handleGiveAdminRole(req.Token, req.DialogueID, req.Username)
			
		default:
			log.Println("received invalid action data")
			return Response {Status: "error", Message: "invalid action"}
	}
}

func handleRegistration(login, password, username string) Response{
	if !isValidatedLogin(login){
		return Response {Status: "error", Message: "incorrect length or invalid symbols in login"}
	}
	
	if !isValidatedPassword(password){
		return Response {Status: "error", Message: "incorrect length or invalid symbols in password"}
	}
	
	if !isValidatedUsername(username){
		return Response {Status: "error", Message: "incorrect length or invalid symbols in username"}
	}
	
	var existingLogin bool
	err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM users WHERE login = $1)`, login).Scan(&existingLogin)
	if err != nil{
		log.Println("error in check user with login")
		return Response{Status: "error", Message: "database error"}
	}
	if existingLogin{
		return Response{Status: "error", Message: "user with such login already exists"}
	}
	
	var existingUsername bool
	err = db.QueryRow (`SELECT EXISTS(SELECT 1 FROM users WHERE username = $1)`, username).Scan(&existingUsername)
	if err != nil{
		log.Println("error in check user with username")
		return Response{Status: "error", Message: "database error"}
	}
	if existingUsername{
		return Response{Status: "error", Message: "user with such username already exists"}
	}
	
	hashedPassword, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil{
		return Response{Status: "error", Message: "password hashing failed"}
	}
	
	_, err = db.Exec("INSERT INTO users (login, password, username) VALUES ($1, $2, $3)", login, string(hashedPassword), username)//hesh
	if err != nil{
		log.Println("database error with creating new column in database after registration", err.Error())
		return Response{Status: "error", Message: "database error: " + err.Error()}
	}
	log.Println("new registration with login ", login)
	return Response{Status: "success", Message: "user registered!"}
}

func handleLogin(login, password string)LoginResponse{
	var hashedRealPassword string
	var username string
	var userID int
	
	if !isValidatedLogin(login){
		return LoginResponse {Status: "error", Message: "incorrect length or invalid symbols in login"}
	}
	
	if !isValidatedPassword(password){
		return LoginResponse {Status: "error", Message: "incorrect length or invalid symbols in password"}
	}
	
	err := db.QueryRow(`SELECT id, password, username FROM users WHERE login = $1`, login).Scan(&userID, &hashedRealPassword, &username)
	if err != nil{
		if err == sql.ErrNoRows{
			log.Println("error while login: (user not found)")
			return LoginResponse{Status: "error", Message: "user not found"}
		}
		log.Println("error in query while login")
		return LoginResponse{Status: "error", Message: "query to database error"}
	}
	
	err = bcrypt.CompareHashAndPassword([]byte(hashedRealPassword), []byte(password))
	if err != nil{
		log.Println("entered incorrect password for user with login ", login)
		return LoginResponse{Status: "error", Message: "invalid password"}
	}
	
	token, err := generateToken()
	if err != nil{
		log.Println("generate token error")
		return LoginResponse{Status: "error", Message: "generate token error"}
	}
	
	expiresAt := time.Now().Add(7 * 24 * time.Hour)
	_, err = db.Exec(`INSERT INTO sessions (user_id, token, expires_at) VALUES ($1, $2, $3)`, userID, token, expiresAt)
	if err != nil{
		log.Println("error of creating session")
		return LoginResponse{Status: "error", Message: "session creation error"}
	}
	log.Println("new log in from ", username)
	return LoginResponse{Status: "success", Message: "you are logged in!", Token: token, UserID: userID, Username: username}
}

func generateToken()(string, error){
	tokenBytes := make([]byte, 32)
	_, err := rand.Read(tokenBytes)
	if err != nil{
		return "", err
	}
	token := base64.URLEncoding.EncodeToString(tokenBytes)
	
	return token, nil
}

func validateToken(token string)(int, error){
	var userID int
	
	err := db.QueryRow(`SELECT user_id FROM sessions WHERE token = $1 and expires_at > NOW()`, token).Scan(&userID)
	if err != nil{
		if err == sql.ErrNoRows{
			return 0, fmt.Errorf("invalid or expired token")
		}
		return 0, err
	}
	newExpiresAt := time.Now().Add(7 * 24 * time.Hour)
	_, err = db.Exec(`UPDATE sessions SET expires_at = $1 WHERE token = $2`, newExpiresAt, token)
	if err != nil{
		log.Println("failed to update expires_at: ", err)
	}
	
	return userID, nil
}

func handleLogOut(token string)Response{
	userID, err := validateToken(token)
	if err != nil{
		log.Println("error of log out, invalid token ", err.Error())
		return Response {Status: "error", Message: "invalid token, error of auth"}
	}

	result, err := db.Exec(`DELETE FROM sessions WHERE token = $1`, token)
	if err != nil{
		log.Println("error in db request while deletion token")
		return Response {Status: "error", Message: "error in db request"}
	}
	rows, _ := result.RowsAffected()
	if rows == 0{
		log.Println("token was checked, but after query was not deleted")
		return Response {Status: "error", Message: "token was checked, but after query was not deleted"}
	}
	
	log.Println("user ", userID, "logged out")
	return Response{Status: "success", Message: "you are logged out"}
}

func handleLogOutAll (token string)Response{
	userID, err := validateToken(token)
	if err != nil{
		log.Println("error of log out, invalid token", err)
		return Response {Status: "error", Message: "invalid token, error of auth"}
	}
	result, err := db.Exec(`DELETE FROM sessions WHERE user_id = $1`, userID)
	if err != nil{
		log.Println("error in db request while deletion all sessions")
		return Response {Status: "error", Message: "error in db request"}
	}
	rows, _ := result.RowsAffected()
	if rows == 0{
		log.Println("token was checked, but after query was not deleted any sessions...")
		return Response {Status: "error", Message: "token was checked, but after query was nothing deleted"}
	}
	
	log.Println("user ", userID, "logged out and deleted all ", rows, " sessions")
	return Response{Status: "success", Message: fmt.Sprintf("you are logged out and deleted %d sessions", rows)}
}

func handleCreateDialogue (token string, usernames []string, name string)Response{
	var dialogueID int
	dialogueType := ""
	var userIDs []int

	creatorID, err := validateToken(token) 
	if err != nil{
		log.Println("error of creation dialogue, invalid token", err)
		return Response {Status: "error", Message: "invalid token, error of auth"}
	}
	
	var invalidUsernames []string
    for _, username := range usernames {
        if !isValidatedUsername(username) {
            invalidUsernames = append(invalidUsernames, username)
        }
    }
    if len(invalidUsernames) > 0 {
        return Response{Status: "error", Message: fmt.Sprintf("Invalid username format: %v", invalidUsernames)}
    }
	
	for _, username := range usernames {
        userID, err := getUserIDByUsername(username)
        if err != nil {
            log.Printf("user not found: %s", username)
            return Response{Status: "error", Message: fmt.Sprintf("user '%s' not found", username)}
        }
        userIDs = append(userIDs, userID)
    }
	
	for _, id := range userIDs{
		if id == creatorID{
			return Response{Status: "error", Message: "try to create dialogue with you??"}
		}
	}
	
	//добавляем в массив айди создателя
	participants := append([]int{creatorID}, userIDs...)
	participants = removeDuplicates(participants)
	
	//проверяем длину массива, если 0 то ошибка, если 1 то личка, если больше то группа
	if len(participants) == 1{
		log.Println("error of creating new dialogue: massive is empty")
		return Response{Status: "error", Message: "massive is empty"}
	}
	if len(participants) == 2{
		dialogueType = "private"
	}
	if len(participants) > 2{
		dialogueType = "group"
	}
	
	//если личка
	if dialogueType == "private"{
		name = ""
		//проверяем что диалога с этими участниками не существует
		_, err := findExistingPrivateDialogue(participants[0], participants[1])
		if err != nil {
			if err != sql.ErrNoRows {
				log.Println("error checking existing private dialogue:", err)
				return Response{Status: "error", Message: "database error"}
			}
		} else {
			log.Println("error creating dialogue: dialogue already exists")
			return Response{Status: "error", Message: "this dialogue already exists"}
		}
	}
		
	//если группа
	if dialogueType == "group"{
		//проверяем наличие имени. если нет то дефолтное
		if name == ""{
			name = "new group"
		}
		//валидация имени и присваивание его группе
		if !isValidatedGroupName(name) {
			log.Println("error of creating new dialogue: invalid group name")
			return Response {Status: "error", Message: "invalid group name"}
		}
	}
		
	//создание диалога
	err = db.QueryRow(`INSERT INTO dialogues (type, created_by, name) VALUES ($1, $2, $3) RETURNING id`, dialogueType, creatorID, name).Scan(&dialogueID)
	if err != nil{
		log.Println("error database while creating dialogue")
		return Response {Status: "error", Message: "error database while creating dialogue"}
	}
	
	//добавление участников в диалог и распределение ролей если это группа
	for _, userID := range participants{
		role := "member"
		if userID == creatorID && dialogueType == "group"{
			role = "admin"
		}
		_, err = db.Exec(`INSERT INTO dialogue_participants (dialogue_id, user_id, role) VALUES ($1, $2, $3)`, dialogueID, userID, role)
		if err != nil{
			log.Println("error of insertion users in new dialogue")
			return Response{Status: "error", Message: "error of insertion users in new dialogue"}
		}
	}
	
	log.Printf("created new %s dialogue with id %d, participants: %v", dialogueType, dialogueID, participants)
	return Response{Status: "success", Message: "dialogue successfully created"}
}

func removeDuplicates(users []int)[]int{
	seen := make(map[int]bool)
	result := []int{}
	for _, user := range users{
		if !seen[user]{
			seen[user] = true
			result = append(result, user)
		}
	}
	return result
}

func isUsersExist(userIDs []int)error{
	query := "SELECT COUNT(*) FROM users WHERE id = ANY($1)"
	var count int
	
	err := db.QueryRow(query, pq.Array(userIDs)).Scan(&count)
	if err != nil{
		log.Println("ERROR: ", err)
		return err
	}
	if count != len(userIDs){
		return fmt.Errorf("some users not found")
	}
	return nil
}

func findExistingPrivateDialogue(user1, user2 int)(int, error){
	var dialogueID int //prodaction warning: неоптимизированный и угроза дубликатов
	query := "SELECT dp1.dialogue_id FROM dialogue_participants dp1 JOIN dialogue_participants dp2 ON dp1.dialogue_id = dp2.dialogue_id JOIN dialogues d ON d.id = dp1.dialogue_id WHERE dp1.user_id = $1 AND dp2.user_id = $2 AND d.type = 'private' AND (SELECT COUNT(*) FROM dialogue_participants WHERE dialogue_id = dp1.dialogue_id) = 2"
		
	err := db.QueryRow(query, user1, user2).Scan(&dialogueID)
	if err != nil{
		return 0, err
	}
	return dialogueID, nil
}

func handleSendMessage(token string, dialogueID int, message string)Response{
	//проверить токен
	senderID, err := validateToken(token)
	if err != nil{
		log.Println("error of sending message: invalid token")
		return Response {Status: "error", Message: "invalid token, error of auth"}
	}
	
	//проверить максимальную длину сообщения, проверить что сообщение не пустое
	if message == "" || len(message) > 5000{
		log.Println("error of sending message: too long or empty")
		return Response{Status: "error", Message: "message too long or empty"}
	}
	
	//проверить что диалог существует
	isExist, err := isDialogueExist(dialogueID)
	if err != nil{
		log.Println("error of checking dialog exist")
		return Response {Status: "error", Message: "error of checking dialog exist"}
	}
	if !isExist{
		log.Println("error while sending message: dialogue does not exist")
		return Response{Status: "error", Message: "error while sending message: dialogue does not exist"}
	}
	
	//проверить что в данном чате есть этот пользователь
	senderInDialogue, err := isUserInChat(dialogueID, senderID)
	if err != nil{
		log.Println("error of checking user in chat")
		return Response {Status: "error", Message: "error of checking user in chat"}
	}
	if !senderInDialogue{
		log.Println("error while sending message: user not in dialogue")
		return Response{Status: "error", Message: "user not in dialogue"}
	}
	
	//если личка, то проверить не заблокирован ли пользователь
	isPrivate, err := isPrivateChat(dialogueID)
	if err != nil{
		log.Println("error of checking private or group")
		return Response {Status: "error", Message: "error of checking private or group"}
	}
	if isPrivate{
		var otherUserID int
		
		err = db.QueryRow(`
        SELECT user_id FROM dialogue_participants 
        WHERE dialogue_id = $1 AND user_id != $2
		LIMIT 1
		`, dialogueID, senderID).Scan(&otherUserID)
		
		if err != nil {
			log.Println("send message: error getting other participant")
			return Response{Status: "error", Message: "Database error"}
		}
		
		blocked, err := isBlocked(senderID, otherUserID)
		if err != nil {
			log.Println("send message: error checking block status")
			return Response{Status: "error", Message: "Database error"}
		}
		if blocked {
			return Response{Status: "error", Message: "Cannot send message: you or the recipient has blocked the other"}
		}
	}
	
	//добавить сообщение в чат
	_, err = db.Exec(`INSERT INTO messages (dialogue_id, sender_id, content) VALUES ($1, $2, $3)`, dialogueID, senderID, message)
	if err != nil{
		log.Println("error of insertion message")
		return Response{Status: "error", Message: "error of insertion message"}
	}
	//уведомление участникам чата
	
	return Response{Status: "success", Message: "message sent"}
}

func isDialogueExist (dialogueID int)(bool, error){
	var exist bool
	query := "SELECT EXISTS(SELECT 1 FROM dialogues WHERE id = $1)"
	err := db.QueryRow(query, dialogueID).Scan(&exist)
	if err != nil{
		log.Print("error or query to database")
		return false, err
	}
	return exist, nil
}

func isUserInChat (dialogueID, senderID int)(bool, error){
	var senderInDialogue bool
	err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM dialogue_participants WHERE dialogue_id = $1 AND user_id = $2)`, dialogueID, senderID).Scan(&senderInDialogue)
	if err != nil{
		log.Println("error of query to database")
		return false, err
	}
	return senderInDialogue, nil
}

func handleGetDialogues (token string)GetDialoguesResponse{
	//проверка токена
	userID, err := validateToken(token)
	if err != nil{
		log.Println("error of getting dialogues: error of auth")
		return GetDialoguesResponse{Status: "error", Message: "error of auth"}
	}
	
	//получение массива из базы данных
	var dialogues []Dialogue
	query := `
        SELECT 
            d.id,
            d.type,
            COALESCE(d.name, '') as dialogue_name,
            -- Последнее сообщение
            (SELECT content FROM messages WHERE dialogue_id = d.id ORDER BY id DESC LIMIT 1) as last_message,
            -- Время последнего сообщения  
            (SELECT created_at FROM messages WHERE dialogue_id = d.id ORDER BY id DESC LIMIT 1) as last_message_time,
            -- Количество непрочитанных (пока заглушка - 0)
            0 as unread_count
        FROM dialogues d
        JOIN dialogue_participants dp ON d.id = dp.dialogue_id
        WHERE dp.user_id = $1
        ORDER BY last_message_time DESC NULLS LAST, d.created_at DESC`
		
	rows, err := db.Query(query, userID)
	if err != nil{
		log.Println("error of query to db in get dialogues")
		return GetDialoguesResponse{Status: "error", Message: "error of database"}
	}
	defer rows.Close()
	
	for rows.Next(){
		var d Dialogue
		var lastMessage, lastMessageTime sql.NullString
		var dialogueName string
		
		err = rows.Scan(&d.Id, &d.Type, &dialogueName, &lastMessage, &lastMessageTime, &d.UnreadCount)
		if err != nil{
			log.Println("error of getting dialogues step 2")
			return GetDialoguesResponse{Status: "error", Message: "error of database"}
		}
		
		if d.Type == "group"{
			if dialogueName == ""{
				d.Title = "new group"
			}else{
				d.Title = dialogueName
			}
		}else{
			var otherUsername string
			err = db.QueryRow(`SELECT u.username FROM users u JOIN dialogue_participants dp ON u.id = dp.user_id WHERE dp.dialogue_id = $1 AND dp.user_id != $2 LIMIT 1`, d.Id, userID).Scan(&otherUsername)
				
			if err != nil{
				d.Title = "Unknown user"
			}else{
				d.Title = otherUsername
			}
		}
		
		if lastMessage.Valid{
			d.LastMessage = lastMessage.String
		}
		if lastMessageTime.Valid{
			d.LastMessageTime, err = time.Parse(time.RFC3339, lastMessageTime.String)
			if err != nil{
				log.Println("error of time.parce")
			}
		}
		
		participants, err := getDialogueParticipants(userID, d.Id)
		if err != nil{
			log.Print("error of getting participants of dialogue")
			continue
		}
		d.Participants = participants
		
		dialogues = append(dialogues, d)
	}
	
	return GetDialoguesResponse{Status: "success", Message: "successfully got dialogues", Dialogues: dialogues}
}

func getDialogueParticipants(userID int, dialogueID int)([]User, error){
	query := `
        SELECT u.id, u.username 
        FROM users u
        JOIN dialogue_participants dp ON u.id = dp.user_id
        WHERE dp.dialogue_id = $1 AND dp.user_id != $2
        ORDER BY u.username`
		
	rows, err := db.Query(query, dialogueID, userID)
	if err != nil{
		return nil, err
	}
	defer rows.Close()
	
	var participants []User
	for rows.Next() {
		var user User
		err = rows.Scan(&user.Id, &user.Username)
		if err != nil{
			return nil, err
		}
		participants = append(participants, user)
	}
	
	return participants, nil
}

func handleGetMessages (token string, dialogueID, limit, offset int)GetMessagesResponse{
	//проверить токен
	userID, err := validateToken(token)
	if err != nil{
		log.Println("error of getting messages: error of auth")
		return GetMessagesResponse {Status: "error", Message: "error of auth"}
	}
	
	//проверить что диалог существует
	isExist, err := isDialogueExist(dialogueID)
	if err != nil{
		log.Print("error while checking existing dialogue")
		return GetMessagesResponse{Status: "error", Message: "error while checking existing dialogue"}
	}
	if !isExist{
		log.Print("error of getting messages: dialogue does not exist")
		return GetMessagesResponse{Status: "error", Message: "dialogue does not exist"}
	}
	
	//проверить что пользователь есть в этом диалоге
	isInChat, err := isUserInChat(dialogueID, userID)
	if err != nil{
		log.Print("error while checking user in chat")
		return GetMessagesResponse{Status: "error", Message: "error while checking user in chat"}
	}
	if !isInChat{
		log.Print("error of getting messages: user does not in chat")
		return GetMessagesResponse{Status: "error", Message: "user does not in chat"}
	}
	
	//извлечь историю сообщений
	messages, totalCount, hasMore, err := getMessagesFromBD(dialogueID, limit, offset)
	if err != nil{
		log.Println("error of getting messages")
		return GetMessagesResponse {Status: "error", Message: "error of getting messages"}
	}
	
	return GetMessagesResponse {Status: "success", Message: "messages got", Messages: messages, TotalCount: totalCount, HasMore: hasMore}
}

func getMessagesFromBD(dialogueID, limit, offset int)([]Message, int, bool, error){
	//валидация лимита
	if limit < 1 || limit > 100 {
		limit = 50
	}
	
	//валидация офсета
	if offset < 0{
		offset = 0
	}
	
	//объявление всех необходимых переменных
	var messages []Message
	var totalCount int
	var hasMore bool
	hasMore = false
	
	//выполнение запроса
	query := `
        SELECT 
            m.id,
            m.sender_id,
            u.username as sender_name,
            m.content,
            m.created_at
        FROM messages m
        JOIN users u ON m.sender_id = u.id
        WHERE m.dialogue_id = $1
        ORDER BY m.created_at DESC  -- или ASC/DESC в зависимости от нужного порядка
        LIMIT $2 OFFSET $3`
	rows, err := db.Query(query, dialogueID, limit, offset)
	if err != nil{
		log.Println("error of query to database while getting messages")
		return nil, 0, false, err
	}
	defer rows.Close()
	
	//присвоение переменным значений
	for rows.Next(){
		var msg Message
		err := rows.Scan(&msg.ID, &msg.SenderID, &msg.SenderUsername, &msg.Content, &msg.SentAt)
		if err != nil{
			log.Print(err)//"error in getMessagesFromBD"
			return nil, 0, false, err
		}
		msg.DialogueID = dialogueID
		messages = append(messages, msg)
	}
	
	db.QueryRow("SELECT COUNT(*) FROM messages WHERE dialogue_id = $1", dialogueID).Scan(&totalCount)
	
	if offset + len(messages) < totalCount{
		hasMore = true
	}
	
	//возврат результата
	return messages, totalCount, hasMore, nil
}

func isUserAdminInGroup(userID, dialogueID int) (bool, error) {
    var role string
    err := db.QueryRow(`SELECT role FROM dialogue_participants WHERE dialogue_id = $1 AND user_id = $2`, dialogueID, userID).Scan(&role)
    if err != nil {
        if err == sql.ErrNoRows {
            return false, nil
        }
        return false, err
    }
    return role == "admin", nil
}

func getUserIDByUsername(username string) (int, error) {
    var id int
    err := db.QueryRow(`SELECT id FROM users WHERE username = $1`, username).Scan(&id)
    if err != nil {
        if err == sql.ErrNoRows {
            return 0, fmt.Errorf("user not found")
        }
        return 0, err
    }
    return id, nil
}

func isGroupDialogue(dialogueID int) (bool, error) {
    var dialogueType string
    err := db.QueryRow(`SELECT type FROM dialogues WHERE id = $1`, dialogueID).Scan(&dialogueType)
    if err != nil {
        return false, err
    }
    return dialogueType == "group", nil
}

func addParticipantToDialogue(dialogueID, userID int, role string) error {
    _, err := db.Exec(`INSERT INTO dialogue_participants (dialogue_id, user_id, role) VALUES ($1, $2, $3)`, dialogueID, userID, role)
    return err
}

func handleAddParticipants (token string, dialogueID int, usernames []string) Response{
	adminID, err := validateToken(token)
    if err != nil {
        log.Println("add participants: invalid token")
        return Response{Status: "error", Message: "Authentication failed"}
    }
	
	

    isGroup, err := isGroupDialogue(dialogueID)
    if err != nil {
        log.Println("add participants: error checking dialogue type:", err)
        return Response{Status: "error", Message: "Database error"}
    }
    if !isGroup {
        return Response{Status: "error", Message: "Cannot add participants to a private dialogue"}
    }
 
    isAdmin, err := isUserAdminInGroup(adminID, dialogueID)
    if err != nil {
        log.Println("add participants: error checking admin rights:", err)
        return Response{Status: "error", Message: "Database error"}
    }
    if !isAdmin {
        return Response{Status: "error", Message: "Only group admins can add participants"}
    }

	var invalidUsernames []string
    for _, username := range usernames {
        if !isValidatedUsername(username) {
            invalidUsernames = append(invalidUsernames, username)
        }
    }
    if len(invalidUsernames) > 0 {
        return Response{Status: "error", Message: fmt.Sprintf("Invalid username format: %v", invalidUsernames)}
    }

    var userIDs []int
    var notFound []string
    for _, username := range usernames {
        uid, err := getUserIDByUsername(username)
        if err != nil {
            if err.Error() == "user not found" {
                notFound = append(notFound, username)
            } else {
                log.Printf("add participants: error getting ID for username %s: %v", username, err)
                return Response{Status: "error", Message: "Database error"}
            }
            continue
        }
        if uid == adminID {
            continue 
        }
        userIDs = append(userIDs, uid)
    }

    if len(notFound) > 0 {
        return Response{Status: "error", Message: fmt.Sprintf("Users not found: %v", notFound)}
    }

    if len(userIDs) == 0 {
        return Response{Status: "error", Message: "No valid users to add"}
    }

    var addedCount int
    for _, uid := range userIDs {
        exists, err := isUserInChat(dialogueID, uid)
        if err != nil {
            log.Println("add participants: error checking existing participant:", err)
            continue
        }
        if !exists {
            err = addParticipantToDialogue(dialogueID, uid, "member")
            if err != nil {
                log.Printf("add participants: failed to add user %d: %v", uid, err)
            } else {
                addedCount++
            }
        }
    }

    log.Printf("Added %d participants to dialogue %d by admin %d", addedCount, dialogueID, adminID)
	
    return Response{Status: "success", Message: fmt.Sprintf("Added %d participants", addedCount)}
}

func handleRemoveParticipant(token string, dialogueID int, username string) Response{
    adminID, err := validateToken(token)
    if err != nil {
        log.Println("remove participant: invalid token")
        return Response{Status: "error", Message: "Authentication failed"}
    }
	
	if !isValidatedUsername(username) {
		return Response {Status: "error", Message: "invalid username"}
	}

	targetUserID, err := getUserIDByUsername(username)
	if err != nil{
		if err.Error() == "user not found" {
                return Response {Status: "error", Message: "user not found"}
            } else {
                log.Printf("remove participant: error getting ID for username %s: %v", username, err)
                return Response{Status: "error", Message: "Database error"}
            }
	}

    if adminID == targetUserID {
        return Response{Status: "error", Message: "Use 'leave_group' to remove yourself"}
    }

    isGroup, err := isGroupDialogue(dialogueID)
    if err != nil {
        log.Println("remove participant: error checking dialogue type:", err)
        return Response{Status: "error", Message: "Database error"}
    }
    if !isGroup {
        return Response{Status: "error", Message: "Cannot remove participants from a private dialogue"}
    }

    isAdmin, err := isUserAdminInGroup(adminID, dialogueID)
    if err != nil {
        log.Println("remove participant: error checking admin rights:", err)
        return Response{Status: "error", Message: "Database error"}
    }
    if !isAdmin {
        return Response{Status: "error", Message: "Only group admins can remove participants"}
    }

    isInChat, err := isUserInChat(dialogueID, targetUserID)
    if err != nil {
        log.Println("remove participant: error checking user in chat:", err)
        return Response{Status: "error", Message: "Database error"}
    }
    if !isInChat {
        return Response{Status: "error", Message: "User is not a participant of this dialogue"}
    }

    result, err := db.Exec(`DELETE FROM dialogue_participants WHERE dialogue_id = $1 AND user_id = $2`, dialogueID, targetUserID)
    if err != nil {
        log.Println("remove participant: database error:", err)
        return Response{Status: "error", Message: "Database error"}
    }
    rows, _ := result.RowsAffected()
    if rows == 0 {
        return Response{Status: "error", Message: "Failed to remove participant"}
    }

    log.Printf("Admin %d removed user %d from dialogue %d", adminID, targetUserID, dialogueID)
	
    return Response{Status: "success", Message: "Participant removed"}
}

func handleLeaveGroup(token string, dialogueID int) Response {
    userID, err := validateToken(token)
    if err != nil {
        log.Println("leave group: invalid token")
        return Response{Status: "error", Message: "Authentication failed"}
    }

    isGroup, err := isGroupDialogue(dialogueID)
    if err != nil {
        log.Println("leave group: error checking dialogue type:", err)
        return Response{Status: "error", Message: "Database error"}
    }
    if !isGroup {
        return Response{Status: "error", Message: "Cannot leave a private dialogue"}
    }

    isInChat, err := isUserInChat(dialogueID, userID)
    if err != nil {
        log.Println("leave group: error checking user in chat:", err)
        return Response{Status: "error", Message: "Database error"}
    }
    if !isInChat {
        return Response{Status: "error", Message: "You are not a participant of this dialogue"}
    }

    result, err := db.Exec(`DELETE FROM dialogue_participants WHERE dialogue_id = $1 AND user_id = $2`, dialogueID, userID)
    if err != nil {
        log.Println("leave group: database error:", err)
        return Response{Status: "error", Message: "Database error"}
    }
    rows, _ := result.RowsAffected()
    if rows == 0 {
        return Response{Status: "error", Message: "Failed to leave group"}
    }

    log.Printf("User %d left dialogue %d", userID, dialogueID)
	
    return Response{Status: "success", Message: "You have left the group"}
}

func handleChangeGroupName(token string, dialogueID int, name string) Response{
    adminID, err := validateToken(token)
    if err != nil {
        log.Println("change group name: invalid token")
        return Response{Status: "error", Message: "Authentication failed"}
    }

    if !isValidatedGroupName(name) {
        return Response{Status: "error", Message: "invalid group name"}
    }

    isGroup, err := isGroupDialogue(dialogueID)
    if err != nil {
        log.Println("change group name: error checking dialogue type:", err)
        return Response{Status: "error", Message: "Database error"}
    }
    if !isGroup {
        return Response{Status: "error", Message: "Cannot rename a private dialogue"}
    }

    isAdmin, err := isUserAdminInGroup(adminID, dialogueID)
    if err != nil {
        log.Println("change group name: error checking admin rights:", err)
        return Response{Status: "error", Message: "Database error"}
    }
    if !isAdmin {
        return Response{Status: "error", Message: "Only group admins can change the group name"}
    }

    _, err = db.Exec(`UPDATE dialogues SET name = $1 WHERE id = $2`, name, dialogueID)
    if err != nil {
        log.Println("change group name: database error:", err)
        return Response{Status: "error", Message: "Database error"}
    }

    log.Printf("Admin %d changed dialogue %d name to '%s'", adminID, dialogueID, name)
	
    return Response{Status: "success", Message: "Group name updated"}
}

func handleBlockUser(token string, username string) Response {
    userID, err := validateToken(token)
    if err != nil {
        log.Println("block user: invalid token")
        return Response{Status: "error", Message: "Authentication failed"}
    }
	
	if !isValidatedUsername(username) {
		return Response{Status: "error", Message: "invalid username"}
	}

    blockedUserID, err := getUserIDByUsername(username)
    if err != nil {
        log.Println("block user: user not found:", username)
        return Response{Status: "error", Message: "User not found"}
    }

    if userID == blockedUserID {
        return Response{Status: "error", Message: "You cannot block yourself"}
    }

    var exists bool
    err = db.QueryRow(`SELECT EXISTS(SELECT 1 FROM blocked_users WHERE user_id = $1 AND blocked_user_id = $2)`, userID, blockedUserID).Scan(&exists)
    if err != nil {
        log.Println("block user: database error checking existing block:", err)
        return Response{Status: "error", Message: "Database error"}
    }
    if exists {
        return Response{Status: "error", Message: "User already blocked"}
    }

    _, err = db.Exec(`INSERT INTO blocked_users (user_id, blocked_user_id) VALUES ($1, $2)`, userID, blockedUserID)
    if err != nil {
        log.Println("block user: database error inserting block:", err)
        return Response{Status: "error", Message: "Database error"}
    }

    log.Printf("User %d blocked user %d", userID, blockedUserID)
    return Response{Status: "success", Message: "User blocked"}
}

func isBlocked(userID1, userID2 int) (bool, error) {
    var exists bool
    err := db.QueryRow(`
        SELECT EXISTS(
            SELECT 1 FROM blocked_users 
            WHERE (user_id = $1 AND blocked_user_id = $2) 
               OR (user_id = $2 AND blocked_user_id = $1)
        )`, userID1, userID2).Scan(&exists)
    return exists, err
}

func isPrivateChat(dialogueID int) (bool, error) {
    var dialogueType string
    err := db.QueryRow(`SELECT type FROM dialogues WHERE id = $1`, dialogueID).Scan(&dialogueType)
    if err != nil {
        if err == sql.ErrNoRows {
            return false, fmt.Errorf("dialogue with id %d not found", dialogueID)
        }
        return false, err
    }
    return dialogueType == "private", nil
}

func handleGiveAdminRole(token string, dialogueID int, username string) Response {
    // Проверка токена
    adminID, err := validateToken(token)
    if err != nil {
        log.Println("give admin role: invalid token", err)
        return Response{Status: "error", Message: "authentication failed"}
    }
	
	if !isValidatedUsername (username) {
		return Response{Status: "error", Message: "invalid username"}
	}

    // Получить ID пользователя по username
    targetUserID, err := getUserIDByUsername(username)
    if err != nil {
        log.Printf("give admin role: user '%s' not found", username)
        return Response{Status: "error", Message: fmt.Sprintf("user '%s' not found", username)}
    }

    // Проверить, что диалог существует и является группой
    isGroup, err := isGroupDialogue(dialogueID)
    if err != nil {
        log.Println("give admin role: error checking dialogue type:", err)
        return Response{Status: "error", Message: "database error"}
    }
    if !isGroup {
        return Response{Status: "error", Message: "cannot give admin role in private dialogue"}
    }

    // Проверить, что текущий пользователь является администратором
    isAdmin, err := isUserAdminInGroup(adminID, dialogueID)
    if err != nil {
        log.Println("give admin role: error checking admin rights:", err)
        return Response{Status: "error", Message: "database error"}
    }
    if !isAdmin {
        return Response{Status: "error", Message: "only admins can give admin role"}
    }

    // Проверить, что целевой пользователь является участником
    isParticipant, err := isUserInChat(dialogueID, targetUserID)
    if err != nil {
        log.Println("give admin role: error checking participant:", err)
        return Response{Status: "error", Message: "database error"}
    }
    if !isParticipant {
        return Response{Status: "error", Message: "user is not a participant of this dialogue"}
    }

    // Проверить, что целевой пользователь ещё не админ
    var currentRole string
    err = db.QueryRow(`SELECT role FROM dialogue_participants WHERE dialogue_id = $1 AND user_id = $2`,
        dialogueID, targetUserID).Scan(&currentRole)
    if err != nil {
        log.Println("give admin role: error fetching current role:", err)
        return Response{Status: "error", Message: "database error"}
    }
    if currentRole == "admin" {
        return Response{Status: "error", Message: "user is already an admin"}
    }

    // Обновить роль
    _, err = db.Exec(`UPDATE dialogue_participants SET role = 'admin' WHERE dialogue_id = $1 AND user_id = $2`,
        dialogueID, targetUserID)
    if err != nil {
        log.Println("give admin role: error updating role:", err)
        return Response{Status: "error", Message: "database error"}
    }

    log.Printf("admin %d gave admin role to user %d in dialogue %d", adminID, targetUserID, dialogueID)
    return Response{Status: "success", Message: "admin role granted"}
}

func isValidatedLogin(login string) bool {
    matched, _ := regexp.MatchString(`^[a-zA-Z0-9._-]{5,49}$`, login)
    return matched
}

func isValidatedPassword(password string) bool {
    matched, err := regexp.MatchString(`^[a-zA-Z0-9!@#$%^&*()_+={}|;:,.<>?/\[\]-]{7,250}$`, password)
    if err != nil {
        log.Println("isValidatedPassword: regexp error:", err)
        return false
    }
    return matched
}

func isValidatedUsername(username string) bool {
    matched, _ := regexp.MatchString(`^[a-zA-Z0-9]{6,99}$`, username)
    return matched
}

func isValidatedGroupName(name string) bool {
    matched, _ := regexp.MatchString(`^[\p{Cyrillic}\p{Latin}\p{N}\p{P}\p{S}\s]{1,50}$`, name)
    if !matched {
        return false
    }

    for _, r := range name {
        if r == '\'' || r == '"' {
            return false
        }
    }
    return true
}

//registration+
//login+
//token generation+
//logging in console+
//log out and all log out+
//продление сессии и очистка старых сессий+
//хэширование+
//удаление дубликатов из массива+
//проверка существования пользователей в данном массиве+
//проверка наличия лички между пользователями+
//new conversation+
//добавить проверку чтобы нельзя было создать диалог с самим с собой+
//разобраться с дубликатами в изначальном массиве, а то создастся группа но личка+
//new message+
//получение диалогов+
//история сообщений+
//узнать, я запрашиваю первые 50 сообщений или последние 50?+
//добавление участников в группу+
//кик из группы+
//выйти из группы+
//изменить название группы+
//заблокировать пользователя и не получать сообщения от него. ну и самому не писать ему+
//поиск по юзернейму+
//изменение ролей в группе+
//graceful shutdown+

//уведомления
//исправить заглушку непрочитанных сообщений 0