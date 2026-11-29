import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;


public class Main {
    private static final Map<String, String> store = new ConcurrentHashMap<>();
  public static void main(String[] args){
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    System.out.println("Logs from your program will appear here!");
    int port = 6379; // Initialize port
    try(ServerSocket serverSocket = new ServerSocket(port)){//Creating new server socket that tells os to listen on that particular port
        serverSocket.setReuseAddress(true);//this tester restarts our program often
        while(true){//infinite loop
            Socket clientSocket = serverSocket.accept(); // blocks(pauses) until client connects and then return socket to client
            new Thread(() -> handleClient(clientSocket)).start();// create new threads for each client .start() initiate new thread and main thread loops back to accept() state
        }

    }catch(IOException e){
        System.out.println("IOException"+ e.getMessage());
    }

  }

  public static void handleClient(Socket clientSocket){
        try(clientSocket){
            BufferedReader in = new BufferedReader(
                    new InputStreamReader(clientSocket.getInputStream(), StandardCharsets.UTF_8)
            );
            OutputStream out = clientSocket.getOutputStream();
            String line;
            while((line = in.readLine()) != null){
                if(!line.startsWith("*"))continue;

                int count = Integer.parseInt(line.substring(1));
                List<String> args = new ArrayList<>();
                for(int i = 0; i < count; i++){
                    in.readLine();
                    args.add(in.readLine());
                }
                String command = args.get(0).toUpperCase();
                switch (command){
                    case "PING" -> write(out, "+PONG\r\n");
                    case "ECHO" -> {
                        if (args.size() < 2) {
                            write(out, "-ERR wrong number of arguments for 'echo' command");
                            break;
                        }
                        write(out, bulkString(args.get(1)));
                    }
                    case "SET" -> {
                        if(args.size() < 3){
                            write(out, "-ERR wrong number of arguments for 'set' command");
                            break;
                        }
                            store.put(args.get(1), args.get(2));
                            write(out, "+OK\r\n");

                    }
                    case "GET" -> {
                        if(args.size() < 2){
                            write(out, "-ERR wrong number of arguments for 'get' command");
                            break;
                        }
                        String value = store.get(args.get(1));
                        if(value == null){
                            write(out, "-1\r\n"); //not found value for given key or key doesnt exist
                        }
                        write(out, bulkString(value));
                    }

                    default -> write(out, "-ERR unknown command\n" + args.get(0) + "\r\n");
                }
            }
        }catch (IOException e){
            System.out.println("IOException" +e.getMessage());
        }
  }
  public static String bulkString(String s){
      int len = s.getBytes(StandardCharsets.UTF_8).length;
      return "$" + len + "\r\n" + s + "\r\n";
  }
  public static void write(OutputStream out, String response) throws IOException{
      out.write(response.getBytes(StandardCharsets.UTF_8));
      out.flush();
  }
}
