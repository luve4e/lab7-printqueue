CXX      := g++
CXXFLAGS := -std=c++17 -O2 -Wall -Wextra -pthread

all: server client helper

server: server.cpp
	$(CXX) $(CXXFLAGS) -o $@ $^

client: client.cpp
	$(CXX) $(CXXFLAGS) -o $@ $^

helper: helper.cpp
	$(CXX) $(CXXFLAGS) -o $@ $^

clean:
	rm -f server client helper

.PHONY: all clean
