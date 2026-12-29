// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package queryparam

import (
	"net/url"
	"slices"
	"testing"
)

func TestCSV(t *testing.T) {
	tests := []struct {
		query   string
		want    []string
		wantErr string
	}{
		{query: "", want: nil},
		{query: "tags=a", want: []string{"a"}},
		{query: "tags=+a+,,b+", want: []string{"a", "b"}},
		{query: "tags=,,", wantErr: "invalid tags: no values"},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			query, err := url.ParseQuery(tt.query)
			if err != nil {
				t.Fatal(err)
			}
			got, err := CSV(query, "tags")
			if tt.wantErr != "" {
				if err == nil || err.Error() != tt.wantErr {
					t.Fatalf("error = %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil || !slices.Equal(got, tt.want) {
				t.Fatalf("CSV() = %q, %v, want %q", got, err, tt.want)
			}
		})
	}
}

func TestPositiveInt(t *testing.T) {
	tests := []struct {
		query   string
		want    int
		wantErr string
	}{
		{query: "", want: 100},
		{query: "page_size=+7+", want: 7},
		{query: "page_size=200", want: 200},
		{query: "page_size=x", wantErr: "invalid page_size: must be an integer between 1 and 200"},
		{query: "page_size=0", wantErr: "invalid page_size: must be at least 1"},
		{query: "page_size=201", wantErr: "invalid page_size: 201 exceeds the maximum of 200"},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			query, err := url.ParseQuery(tt.query)
			if err != nil {
				t.Fatal(err)
			}
			got, err := PositiveInt(query, "page_size", 100, 200)
			if tt.wantErr != "" {
				if err == nil || err.Error() != tt.wantErr {
					t.Fatalf("error = %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("PositiveInt() = %d, %v, want %d", got, err, tt.want)
			}
		})
	}
}
