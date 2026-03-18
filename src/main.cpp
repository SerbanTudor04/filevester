#include "filevester/node.h"
#include <iostream>
#include <string>
#include <sstream>

int main(int argc, char* argv[]) {
    if (argc != 2) {
        std::cerr << "Usage: " << argv[0] << " <listen_port>\n";
        return 1;
    }

    int port = std::stoi(argv[1]);
    filevester::Node local_node(port);
    local_node.start();

    std::cout << "Filevester Interactive Shell\n";
    std::cout << "Commands:\n";
    std::cout << "  send <target_ip> <target_port> <filepath>\n";
    std::cout << "  exit\n";

    std::string line;
    while (true) {
        std::cout << "> ";
        std::getline(std::cin, line);
        if (line.empty()) continue;

        std::stringstream ss(line);
        std::string command;
        ss >> command;

        if (command == "exit") {
            break;
        } else if (command == "send") {
            std::string ip, target_port_str, filepath;
            ss >> ip >> target_port_str >> filepath;
            if (ip.empty() || target_port_str.empty() || filepath.empty()) {
                std::cout << "Invalid format. Use: send <ip> <port> <filepath>\n";
                continue;
            }
            local_node.send_file(ip, std::stoi(target_port_str), filepath);
        } else {
            std::cout << "Unknown command.\n";
        }
    }

    local_node.stop();
    return 0;
}