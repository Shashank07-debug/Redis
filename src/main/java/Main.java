import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;

public class Main {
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
            InputStream in = clientSocket.getInputStream();// to read bytes from client
            OutputStream out = clientSocket.getOutputStream();// to return bytes to client
            byte[] buffer = new byte[1024];//socket can only read bytes
            while(in.read(buffer) != -1){//if client disconnects then its -1 or else it is no of bytes
                out.write("+PONG\r\n".getBytes()); // simple output string \r\n represents end of sentence
                out.flush();
            }
        }catch (IOException e){
            System.out.println("IOException" +e.getMessage());
        }
  }
}
