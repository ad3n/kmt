package db

import (
	"bufio"
	"fmt"
	"io"
	"strings"
	"testing"
)

func TestKeyValueCompatibility(t *testing.T) {
	cases := []struct {
		line string
		name string
	}{
		{"INSERT INTO public.users VALUES (123, 'Alice');", "public.users"},
		{"INSERT INTO public.users VALUES ('a,b', 'Alice');", "public.users"},
		{"INSERT INTO public.users VALUES ('it''s,a', 1);", "public.users"},
		{"INSERT INTO public.users VALUES (\n123", "public.users"},
		{"INSERT INTO public.users VALUES (NULL);", "public.users"},
		{"INSERT INTO public.users VALUES (  日本語  , 1);", "public.users"},
		{"INSERT INTO public.other VALUES (1);", "public.users"},
		{"INSERT INTO public.users VALUESX(1);", "public.users"},
		{"INSERT INTO  VALUES (1);", ""},
		{"", "public.users"},
		{"INSERT INTO \"odd%s\" VALUES (1);", "\"odd%s\""},
		{"INSERT INTO public." + strings.Repeat("long", 64) + " VALUES (1);", "public." + strings.Repeat("long", 64)},
	}

	for _, tc := range cases {
		for _, between := range []bool{false, true} {
			line := strings.TrimPrefix(tc.line, fmt.Sprintf(SQL_INSERT_INTO_START, tc.name))
			if between {
				line = strings.TrimSuffix(line, SQL_INSERT_INTO_CLOSE)
			}

			want := string(firstValue([]byte(line)))
			if got := string(keyValue([]byte(tc.line), tc.name, between)); got != want {
				t.Fatalf("keyValue(%q, %q, %v) = %q, want %q", tc.line, tc.name, between, got, want)
			}
		}
	}
}

func TestDumpLineOwnership(t *testing.T) {
	for i := range 16 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			lines := []string{
				"CREATE TABLE public.users (id integer);",
				"",
				"INSERT INTO public.users VALUES (1, '" + strings.Repeat("x", 128*1024) + "');",
				"INSERT INTO public.users VALUES (",
				"2",
				");",
				"final line without newline",
			}
			reader := acquireDumpReader(strings.NewReader(strings.Join(lines, "\n")))
			got := make([]string, 0, len(lines))
			for range lines {
				line, err := readDumpBytes(reader)
				if err != nil {
					t.Fatal(err)
				}

				got = append(got, string(line))
			}

			if _, err := readDumpBytes(reader); err != io.EOF {
				t.Fatalf("final error = %v, want EOF", err)
			}

			releaseDumpReader(reader)

			reader = acquireDumpReader(strings.NewReader(strings.Repeat("z", 64*1024)))
			defer releaseDumpReader(reader)

			if _, err := readDumpBytes(reader); err != nil {
				t.Fatal(err)
			}

			for j := range lines {
				if got[j] != lines[j] {
					t.Fatalf("retained line %d changed", j)
				}
			}
		})
	}
}

func BenchmarkTableKeyValue(b *testing.B) {
	line := []byte("INSERT INTO public.users VALUES (123, 'Alice');")
	b.ReportAllocs()
	for b.Loop() {
		if got := keyValue(line, "public.users", true); string(got) != "123" {
			b.Fatal(got)
		}
	}
}

func BenchmarkDumpReader(b *testing.B) {
	input := strings.Repeat("INSERT INTO public.users VALUES (123, 'Alice');\n", 100)
	var source strings.Reader
	b.ReportAllocs()
	for b.Loop() {
		source.Reset(input)
		reader := acquireDumpReader(&source)
		for {
			_, err := readDumpBytes(reader)
			if err == io.EOF {
				break
			}

			if err != nil {
				b.Fatal(err)
			}
		}

		releaseDumpReader(reader)
	}
}

func TestKeyValueZeroAllocation(t *testing.T) {
	name := "public." + strings.Repeat("long", 64)
	line := []byte(fmt.Sprintf(SQL_INSERT_INTO_START, name) + "123, 'Alice');")
	allocs := testing.AllocsPerRun(1000, func() {
		if got := keyValue(line, name, true); string(got) != "123" {
			t.Fatal(got)
		}
	})
	if allocs != 0 {
		t.Fatalf("keyValue allocated %g times, want zero", allocs)
	}
}

func FuzzKeyValueCompatibility(f *testing.F) {
	f.Add("INSERT INTO public.users VALUES ('a,b', 1);", "public.users", true)
	f.Add("INSERT INTO public.users VALUES (\n1", "public.users", false)
	f.Add("INSERT INTO public.users VALUESX(1);", "public.users", true)
	f.Add("", "", false)
	f.Fuzz(func(t *testing.T, line, name string, between bool) {
		original := strings.TrimPrefix(line, fmt.Sprintf(SQL_INSERT_INTO_START, name))
		if between {
			original = strings.TrimSuffix(original, SQL_INSERT_INTO_CLOSE)
		}

		if got, want := string(keyValue([]byte(line), name, between)), string(firstValue([]byte(original))); got != want {
			t.Fatalf("keyValue = %q, want %q", got, want)
		}
	})
}

func BenchmarkDumpInserts(b *testing.B) {
	input := strings.Repeat("INSERT INTO public.users VALUES (123, 'Alice');\n", 100)
	var source strings.Reader
	reader := acquireDumpReader(&source)
	defer releaseDumpReader(reader)

	up := bufio.NewWriter(io.Discard)
	down := bufio.NewWriter(io.Discard)
	b.ReportAllocs()
	for b.Loop() {
		source.Reset(input)
		reader.Reset(&source)
		var inserts dumpInserts
		for range 100 {
			line, err := readDumpBytes(reader)
			if err != nil {
				b.Fatal(err)
			}

			if err := inserts.write(line, "public.users", "id", up, down); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func TestDumpInsertsZeroAllocation(t *testing.T) {
	const input = "INSERT INTO public.users VALUES (123, 'Alice\nSmith');\n"
	source := strings.NewReader(input)
	reader := acquireDumpReader(source)
	defer releaseDumpReader(reader)

	up := bufio.NewWriter(io.Discard)
	down := bufio.NewWriter(io.Discard)
	allocs := testing.AllocsPerRun(1000, func() {
		source.Reset(input)
		reader.Reset(source)
		var inserts dumpInserts
		for range 2 {
			line, err := readDumpBytes(reader)
			if err != nil {
				t.Fatal(err)
			}

			if err := inserts.write(line, "public.users", "id", up, down); err != nil {
				t.Fatal(err)
			}
		}
	})
	if allocs != 0 {
		t.Fatalf("multiline INSERT allocated %g times, want zero", allocs)
	}
}

func BenchmarkDumpText(b *testing.B) {
	for _, size := range []int{16, 256, 4096, 32768} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			line := []byte("INSERT INTO public.users VALUES (123, '" + strings.Repeat("x", size) + "');")
			up := bufio.NewWriter(io.Discard)
			down := bufio.NewWriter(io.Discard)
			var inserts dumpInserts
			b.SetBytes(int64(len(line)))
			b.ReportAllocs()
			for b.Loop() {
				if err := inserts.write(line, "public.users", "id", up, down); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestInsertQuoteStateLongText(t *testing.T) {
	text := strings.Repeat("x", 256)
	tests := []struct {
		line        string
		start       byte
		want        byte
		escapes     bool
		wantEscapes bool
	}{
		{"'" + text + "''" + text + "');", 0, 0, false, false},
		{"'" + text + ");", 0, '\'', false, false},
		{text + "' || E'abc", '\'', '\'', false, true},
		{text + "\"\"" + text + "\"", '"', 0, false, false},
		{"E'" + text + "\\'" + text, 0, '\'', false, true},
		{text + "\\'" + text + "'", '\'', 0, true, false},
		{"'" + text + "\\'", 0, 0, false, false},
	}

	for i, tc := range tests {
		quote, escapes := insertQuoteState([]byte(tc.line), tc.start, tc.escapes)
		if quote != tc.want || escapes != tc.wantEscapes {
			t.Errorf("case %d got (%q, %v), want (%q, %v)", i, quote, escapes, tc.want, tc.wantEscapes)
		}
	}
}
