package task

import (
	"context"
	"strings"
	"unicode/utf8"
)

type TaskProcessor interface {
	Validate(input TaskInput) error
	Process(input TaskInput) (TaskResult, error)
	ProcessWithContext(ctx context.Context, input TaskInput) (TaskResult, error)
}

type TextAnalyzer struct{}

func NewTextAnalyzer() *TextAnalyzer {
	return &TextAnalyzer{}
}

func (a *TextAnalyzer) Validate(input TaskInput) error {
	if strings.TrimSpace(input.Text) == "" {
		return ErrInvalidInput
	}
	return nil
}

func (a *TextAnalyzer) Process(input TaskInput) (TaskResult, error) {
	return a.ProcessWithContext(context.Background(), input)
}

func (a *TextAnalyzer) ProcessWithContext(ctx context.Context, input TaskInput) (TaskResult, error) {
	if err := ctx.Err(); err != nil {
		return TaskResult{}, err
	}
	if err := a.Validate(input); err != nil {
		return TaskResult{}, err
	}

	text := input.Text
	words := strings.Fields(text)
	if err := ctx.Err(); err != nil {
		return TaskResult{}, err
	}

	wordCount := len(words)
	charCount := len(text)
	runeCount := utf8.RuneCountInString(text)

	lineCount := 0
	if len(text) > 0 {
		lineCount = strings.Count(text, "\n") + 1
	}

	if err := ctx.Err(); err != nil {
		return TaskResult{}, err
	}

	return TaskResult{
		WordCount:      wordCount,
		CharacterCount: charCount,
		RuneCount:      runeCount,
		LineCount:      lineCount,
	}, nil
}