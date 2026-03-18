package main

import (
	"log"
	"time"
	"database/sql"
	
	_ "github.com/lib/pq"
)

func main(){
	connStr := "host=localhost port=5432 user=postgres password=4774950Aa! dbname=homer_db sslmode=disable"
	db, err := sql.Open("postgres", connStr)
	if err != nil{
		log.Fatal("error of connection to database: ", err)
	}
	defer db.Close()
	
	result, err := db.Exec (`DELETE FROM sessions WHERE expires_at < NOW()`)
	if err != nil {
		log.Fatal("error of deletion old sessions: ", err)
	}
	rows, _ := result.RowsAffected()
	log.Print(rows, " old sessions cleaned up")
	time.Sleep(5 * time.Second)
}