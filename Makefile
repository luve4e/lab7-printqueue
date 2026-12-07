CXX      := g++
CXXFLAGS := -std=c++17 -O2 -Wall -Wextra -pthread

all: server client helper

server: server.cpp protocol.cpp helper_link.cpp logger.cpp
	$(CXX) $(CXXFLAGS) -o $@ $^

client: client.cpp protocol.cpp logger.cpp
	$(CXX) $(CXXFLAGS) -o $@ $^

helper: helper.cpp logger.cpp
	$(CXX) $(CXXFLAGS) -o $@ $^

clean:
	rm -f server client helper

.PHONY: all clean
