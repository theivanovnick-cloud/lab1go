package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"
)

// Post структура для данных из JSONPlaceholder
type Post struct {
	UserID int    `json:"userId"`
	ID     int    `json:"id"`
	Title  string `json:"title"`
	Body   string `json:"body"`
}

// FormattedPost структура для обработанных данных
type FormattedPost struct {
	OriginalID  int
	ShortTitle  string
	ShortBody   string
	WordCount   int
	ProcessedAt time.Time
}

// PostError для обработки ошибок в конвейере
type PostError struct {
	PostID  int
	Err     error
	Message string
}

func (e PostError) Error() string {
	return fmt.Sprintf("post %d: %s - %v", e.PostID, e.Message, e.Err)
}

// ---------- Этапы конвейера ----------

// Stage 1: Получение данных из API
func fetchPosts(limit int) <-chan interface{} {
	out := make(chan interface{})

	go func() {
		defer close(out)

		url := "https://jsonplaceholder.typicode.com/posts"
		if limit > 0 {
			url = fmt.Sprintf("%s?_limit=%d", url, limit)
		}

		resp, err := http.Get(url)
		if err != nil {
			out <- PostError{PostID: -1, Err: err, Message: "HTTP request failed"}
			return
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			out <- PostError{PostID: -1, Err: fmt.Errorf("status: %s", resp.Status), Message: "API error"}
			return
		}

		var posts []Post
		if err := json.NewDecoder(resp.Body).Decode(&posts); err != nil {
			out <- PostError{PostID: -1, Err: err, Message: "JSON decode failed"}
			return
		}

		for _, post := range posts {
			out <- post
		}
	}()

	return out
}

// Stage 2: Обработка постов (Fan-out)
func processPosts(in <-chan interface{}) <-chan interface{} {
	out := make(chan interface{})

	go func() {
		defer close(out)

		for item := range in {
			switch v := item.(type) {
			case Post:
				// Обработка поста
				formatted := FormattedPost{
					OriginalID:  v.ID,
					ShortTitle:  truncateString(v.Title, 30),
					ShortBody:   truncateString(v.Body, 50),
					WordCount:   len(strings.Fields(v.Body)),
					ProcessedAt: time.Now(),
				}
				out <- formatted

			case PostError:
				out <- v // Пробрасываем ошибку дальше

			default:
				out <- PostError{
					PostID:  -1,
					Err:     fmt.Errorf("unknown type: %T", v),
					Message: "type assertion failed",
				}
			}
		}
	}()

	return out
}

// Stage 3: Дополнительная обработка (Fan-in)
func enhancePosts(in1, in2 <-chan interface{}) <-chan interface{} {
	out := make(chan interface{})

	go func() {
		defer close(out)

		// Fan-in: объединяем два канала
		for in1 != nil || in2 != nil {
			select {
			case val1, ok := <-in1:
				if !ok {
					in1 = nil
					continue
				}
				out <- val1

			case val2, ok := <-in2:
				if !ok {
					in2 = nil
					continue
				}
				out <- val2
			}
		}
	}()

	return out
}

// Stage 4: Форматирование вывода
func formatOutput(in <-chan interface{}, format string) {
	var posts []FormattedPost
	var errors []PostError

	for item := range in {
		switch v := item.(type) {
		case FormattedPost:
			posts = append(posts, v)
		case PostError:
			errors = append(errors, v)
		}
	}

	// Вывод результатов
	switch format {
	case "json":
		outputJSON(posts, errors)
	case "table":
		outputTable(posts, errors)
	default:
		outputSimple(posts, errors)
	}
}

// Вспомогательные функции для вывода
func truncateString(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen-3] + "..."
}

func outputSimple(posts []FormattedPost, errors []PostError) {
	fmt.Println("\n📊 ОБРАБОТАННЫЕ ПОСТЫ:")
	fmt.Println(strings.Repeat("=", 80))

	for i, post := range posts {
		fmt.Printf("\n📝 Пост #%d (ID: %d)\n", i+1, post.OriginalID)
		fmt.Printf("   Заголовок: %s\n", post.ShortTitle)
		fmt.Printf("   Содержание: %s\n", post.ShortBody)
		fmt.Printf("   Количество слов: %d\n", post.WordCount)
		fmt.Printf("   Обработан: %s\n", post.ProcessedAt.Format("15:04:05"))
		fmt.Println(strings.Repeat("-", 50))
	}

	if len(errors) > 0 {
		fmt.Println("\n❌ ОШИБКИ:")
		for _, err := range errors {
			fmt.Printf("   - %v\n", err)
		}
	}
}

func outputTable(posts []FormattedPost, errors []PostError) {
	fmt.Println("\n📊 ТАБЛИЦА ОБРАБОТАННЫХ ПОСТОВ:")
	fmt.Println(strings.Repeat("=", 80))
	fmt.Printf("%-5s %-30s %-30s %-10s\n", "ID", "Заголовок", "Содержание", "Слов")
	fmt.Println(strings.Repeat("-", 80))

	for _, post := range posts {
		fmt.Printf("%-5d %-30s %-30s %-10d\n",
			post.OriginalID,
			post.ShortTitle,
			post.ShortBody,
			post.WordCount)
	}

	if len(errors) > 0 {
		fmt.Println("\n❌ ОШИБКИ:")
		for _, err := range errors {
			fmt.Printf("   - %v\n", err)
		}
	}
}

func outputJSON(posts []FormattedPost, errors []PostError) {
	result := struct {
		Posts  []FormattedPost `json:"posts"`
		Errors []PostError     `json:"errors,omitempty"`
	}{
		Posts:  posts,
		Errors: errors,
	}

	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		log.Printf("JSON marshaling error: %v", err)
		return
	}
	fmt.Println(string(data))
}

func main() {
	// Парсинг аргументов командной строки
	var (
		limit  = flag.Int("limit", 5, "Количество постов для загрузки")
		format = flag.String("format", "simple", "Формат вывода: simple, table, json")
	)
	flag.Parse()

	// Валидация аргументов
	if *limit <= 0 {
		log.Fatal("Ошибка: limit должен быть положительным числом")
	}

	validFormats := map[string]bool{"simple": true, "table": true, "json": true}
	if !validFormats[*format] {
		log.Fatalf("Ошибка: неверный формат '%s'. Допустимые: simple, table, json", *format)
	}

	log.Printf("Запуск программы: limit=%d, format=%s", *limit, *format)

	// Создание конвейера
	// Stage 1: Получение данных
	postsChan := fetchPosts(*limit)

	// Stage 2: Fan-out - создаем несколько обработчиков
	processor1 := processPosts(postsChan)
	processor2 := processPosts(postsChan)

	// Stage 3: Fan-in - объединяем результаты
	merged := enhancePosts(processor1, processor2)

	// Stage 4: Форматирование и вывод
	formatOutput(merged, *format)
}