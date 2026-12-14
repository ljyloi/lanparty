package protocol

import "testing"

func TestValidateAndMatchEventTopics(t *testing.T) {
	validTopics := []string{
		"game.server.started",
		"system.room.created",
		"bot.announce",
		"custom_v1.ping-pong",
	}
	for _, topic := range validTopics {
		if err := ValidateEventTopic(topic); err != nil {
			t.Fatalf("ValidateEventTopic(%q) unexpected error: %v", topic, err)
		}
	}

	invalidTopics := []string{
		"",
		"a",
		"Game.Started",
		"game..started",
		".game.started",
		"game.started.",
		"game.*",
		"game.server started",
	}
	for _, topic := range invalidTopics {
		if err := ValidateEventTopic(topic); err == nil {
			t.Fatalf("ValidateEventTopic(%q) expected error, got nil", topic)
		}
	}

	validPatterns := []string{
		"*",
		"**",
		"game.*",
		"game.**",
		"game.*.started",
		"system.room.*",
	}
	for _, pat := range validPatterns {
		if err := ValidateTopicPattern(pat); err != nil {
			t.Fatalf("ValidateTopicPattern(%q) unexpected error: %v", pat, err)
		}
	}

	invalidPatterns := []string{
		"",
		"game.**.started",
		"game.foo*",
		"game..*",
		"GAME.*",
	}
	for _, pat := range invalidPatterns {
		if err := ValidateTopicPattern(pat); err == nil {
			t.Fatalf("ValidateTopicPattern(%q) expected error, got nil", pat)
		}
	}

	cases := []struct {
		pattern string
		topic   string
		want    bool
	}{
		{"**", "game.server.started", true},
		{"*", "game", true},
		{"*", "game.started", false},
		{"game.*", "game.started", true},
		{"game.*", "game.server.started", false},
		{"game.**", "game.server.started", true},
		{"game.**", "game", true},
		{"game.*.started", "game.server.started", true},
		{"game.*.started", "game.server.stopped", false},
		{"system.room.*", "system.room.created", true},
		{"system.room.*", "game.room.created", false},
	}
	for _, tc := range cases {
		if got := MatchEventTopic(tc.pattern, tc.topic); got != tc.want {
			t.Fatalf("MatchEventTopic(%q, %q) = %v, want %v", tc.pattern, tc.topic, got, tc.want)
		}
	}
}
