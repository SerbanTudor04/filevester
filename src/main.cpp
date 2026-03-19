#include "filevester/node.h"
#include <iostream>
#include <string>
#include <sstream>
#include <filesystem>

namespace fs = std::filesystem;

int main(int argc, char* argv[]) {
    if (argc != 3) {
        std::cerr << "Usage: " << argv[0] << " <listen_port> <output_dir>\n";
        return 1;
    }

    int         port       = std::stoi(argv[1]);
    std::string output_dir = argv[2];

    if (!fs::exists(output_dir)) {
        std::cout << "[Node] Creating output directory: " << output_dir << "\n";
        fs::create_directories(output_dir);
    }

    filevester::Node local_node(port, output_dir);
    local_node.start();

    std::cout << "Filevester Interactive Shell\n";
    std::cout << "Commands:\n";
    std::cout << "  send <target_ip> <target_port> <filepath>\n";
    std::cout << "  pull <target_ip> <target_port> <remote_filepath>\n";
    std::cout << "  exit\n";

    std::string line;
    while (true) {
        std::cout << "> ";
        std::getline(std::cin, line);
        if (line.empty()) continue;

        std::stringstream ss(line);
        std::string cmd;
        ss >> cmd;

        if (cmd == "exit") {
            break;
        } else if (cmd == "send" || cmd == "pull") {
            std::string ip, port_str, path;
            ss >> ip >> port_str >> path;
            if (ip.empty() || port_str.empty() || path.empty()) {
                std::cout << "Usage: " << cmd << " <ip> <port> <path>\n";
                continue;
            }
            int tport = std::stoi(port_str);
            if (cmd == "send")
                local_node.send_file(ip, tport, path);
            else
                local_node.fetch_file(ip, tport, path);
        } else {
            std::cout << "Unknown command.\n";
        }
    }

    local_node.stop();
    return 0;
}