import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;


public class Main {
    private record Entry(String value, long expiresAt){
        boolean isExpired(){
            return expiresAt != -1 && System.currentTimeMillis() >= expiresAt;
        }
    }

    private static int compareIds(StreamId a, StreamId b){
        int byms = Long.compare(a.ms(), b.ms());
        return byms != 0 ? byms : Long.compare(a.seq(), b.seq());
    }

    private record StreamId(long ms, long seq){}
    private record StreamEntry(StreamId id, List<String> fields){}
    private static class Stream{
        final List<StreamEntry> entries = new ArrayList<>();
    }
    private static class Waiter{
        final CountDownLatch latch = new CountDownLatch(1);
        volatile String value;
    }
    private static final Map<String, Entry> store = new ConcurrentHashMap<>();
    private static final Map<String, List<String>> lists = new ConcurrentHashMap<>();
    private static final Map<String, Deque<Waiter>> waiters = new ConcurrentHashMap<>();
    private static final Map<String, Stream> streams = new ConcurrentHashMap<>();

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
                            write(out, "-ERR wrong number of arguments for 'echo' command\r\n");
                            break;
                        }
                        write(out, bulkString(args.get(1)));
                    }
                    case "SET" -> write(out, handleSet(args));
                    case "GET" -> {
                        if(args.size() < 2){
                            write(out, "-ERR wrong number of arguments for 'get' command\r\n");
                            break;
                        }
                        String key = args.get(1);
                        Entry entry = store.get(key);
                        if(entry == null){
                            write(out, "$-1\r\n"); //not found value for given key or key doesnt exist
                        } else if(entry.isExpired()){
                          store.remove(key, entry);
                          write(out, "$-1\r\n");
                        } else{
                            write(out, bulkString(entry.value()));
                        }
                    }
                    case "RPUSH" -> write(out, handleRpush(args));
                    case "LRANGE" -> write(out, handleLrange(args));
                    case "LPUSH" -> write(out, handleLpush(args));
                    case "LLEN" -> write(out, handleLlen(args));
                    case "LPOP" -> write(out, handleLpop(args));
                    case "BLPOP" -> write(out, handleBlpop(args));
                    case "TYPE" -> write(out, handleType(args));
                    case "XADD" -> write(out, handleXADD(args));

                    default -> write(out, "-ERR unknown command\n" + args.get(0) + "\r\n");
                }
            }
        }catch (IOException e){
            System.out.println("IOException" +e.getMessage());
        }
  }
  public static String handleSet(List<String> args){
      if(args.size() < 3){
          return "-ERR wrong number of arguments for 'set' command\r\n";
      }
      String key = args.get(1);
      String value = args.get(2);
      long expiryTime = -1L;
      if(args.size() >= 5){
          String option = args.get(3).toUpperCase();
          try{
              long amount = Long.parseLong(args.get(4));
              if(amount <= 0){
                  return "-ERR invalid expire time in 'set' command\r\n";
              }
              switch (option){
                  case "PX" -> expiryTime = System.currentTimeMillis() + amount;
                  case "EX" -> expiryTime = System.currentTimeMillis() + amount * 1000;
                  default -> {
                      return "-ERR syntax error\r\n";
                  }
              }
          }catch (NumberFormatException e){
              return "-ERR value is not an integer or out of range\r\n";
          }
      }
      store.put(key, new Entry(value, expiryTime));
      return "+OK\r\n";
  }

  public static String handleRpush(List<String> args){
        if(args.size() < 3){
            return "-ERR wrong number of arguments for 'rpush' command\r\n";
        }
        String key = args.get(1);
        int size;
        List<String> list = lists.computeIfAbsent(key, k -> new ArrayList<>());
        synchronized (list){
            for(int i = 2; i < args.size(); i++){
                list.add(args.get(i));
            }
            size = list.size();
            serveWaiter(key, list);

        }
        return ":" + size + "\r\n";
  }

  public static String handleLrange(List<String> args){
      if(args.size() < 4){
          return "-ERR wrong number of arguments for 'lrange' command\r\n";
      }
      String key = args.get(1);
      int start;
      int stop;
      try{
          start = Integer.parseInt(args.get(2));
          stop = Integer.parseInt(args.get(3));
      }catch (NumberFormatException e){
          return "-ERR value is not an integer or out of range\r\n";
      }
      List<String> list = lists.get(key);
      if(list == null){
          return "*0\r\n";
      }
      List<String> slice;
      synchronized (list){
          int size = list.size();
          if(start < 0) start = Math.max(start + size, 0);
          if(stop < 0) stop = stop + size;
          if(stop >= size) stop = size - 1;
          if(start > stop || start >= size){
              return "*0\r\n";
          }
          slice = new ArrayList<>(list.subList(start, stop + 1));
      }
      StringBuilder sb = new StringBuilder("*").append(slice.size()).append("\r\n");
      for(String element : slice){
          sb.append(bulkString(element));
      }
      return sb.toString();
  }

  public static String handleLpush(List<String> args){
      if(args.size() < 3){
          return "-ERR wrong number of arguments for 'rpush' command\r\n";
      }
      String key = args.get(1);
      List<String> list = lists.computeIfAbsent(key, k -> new ArrayList<>());
      int size;
      synchronized (list){
          for(int i = 2; i < args.size(); i++){
              list.add(0, args.get(i));
          }
          size = list.size();
          serveWaiter(key, list);
      }
      return ":" + size + "\r\n";
  }

  public static String handleLlen(List<String> args){
      if(args.size() != 2){
          return "-ERR wrong number of arguments for 'llen' command\r\n";
      }
      String key = args.get(1);
      List<String> list = lists.get(key);
      if(list == null){
          return ":0\r\n";
      }
      int size;
      synchronized (list){
          size = list.size();
      }
      return ":" + size +"\r\n";
  }

  public static String handleLpop(List<String> args){
      if(args.size() < 2 || args.size() > 3){
          return "-ERR wrong number of arguments for 'llen' command\r\n";
      }
      boolean hasCount = args.size() == 3;

      int count = 1;
      if (hasCount) {
          try {
              count = Integer.parseInt(args.get(2));
          } catch (NumberFormatException e) {
              return "-ERR value is not an integer or out of range\r\n";
          }
          if (count < 0) {
              return "-ERR value is out of range, must be positive\r\n";
          }
      }
      List<String> list = lists.get(args.get(1));
      if(list == null){
          return "$-1\r\n";
      }
      List<String> popped = new ArrayList<>();
      synchronized (list){
          if (list.isEmpty()){
              return "$-1\r\n";
          }
          int toRemove = Math.min(count, list.size());
          for(int i = 0; i < toRemove; i++){
              popped.add(list.remove(0));
          }
      }
      if(!hasCount){
          return bulkString(popped.get(0));
      }
      StringBuilder sb = new StringBuilder("*").append(popped.size()).append("\r\n");
      for(String element : popped){
          sb.append(bulkString(element));
      }
      return sb.toString();

  }

  public static String handleBlpop(List<String> args){
      if(args.size() != 3){
          return "-ERR wrong number of arguments for 'blpop' command\r\n";
      }
      String key = args.get(1);
      double timeoutSec;
      try{
          timeoutSec = Double.parseDouble(args.get(2));
      }catch (NumberFormatException e){
          return "-ERR timeout is not a float or out of range\r\n";
      }
      if(timeoutSec < 0){
          return "-ERR timeout is negative\r\n";
      }
      List<String> list = lists.computeIfAbsent(key, k -> new ArrayList<>());
      Deque<Waiter> queue = waiters.computeIfAbsent(key, k -> new ArrayDeque<>());
      Waiter waiter = new Waiter();
      synchronized (list){
          if(!list.isEmpty() && queue.isEmpty()){
              return blpopReply(key, list.remove(0));
          }
          queue.add(waiter);
      }
      boolean gotValue;
      try{
          if(timeoutSec == 0){
              waiter.latch.await();
              gotValue = true;
          }else{
              gotValue = waiter.latch.await((long) (timeoutSec * 1000), TimeUnit.MILLISECONDS);
          }

      }catch (InterruptedException e){
          Thread.currentThread().interrupt();
          gotValue = false;
      }

      if(!gotValue){
          synchronized (list){
              if(queue.remove(waiter)){
                  return "*-1\r\n";
              }
          }

      }
      return blpopReply(key, waiter.value);
  }

  private static String handleType(List<String> args){
      if(args.size() != 2){
          return "-ERR wrong number of arguments for 'type' command\r\n";
      }
      String key = args.get(1);
      Entry entry = store.get(key);
      if(entry != null){
          if(entry.isExpired()){
              store.remove(key, entry);
          } else {
              return "+string\r\n";
          }
      }
      List<String> list = lists.get(key);
      if(list != null){
          synchronized (list){
              if(!list.isEmpty()){
                  return "+list\r\n";
              }
          }
      }
      if (streams.containsKey(key)){
          return "+stream\r\n";
      }
      return "+none\r\n";
  }

  private static String handleXADD(List<String> args) {
      if (args.size() < 5 || (args.size() - 3) % 2 != 0) {
          return "-ERR wrong number of arguments for 'xadd' command\r\n";
      }
      String key = args.get(1);
      String idText = args.get(2);
      long ms = 0;
      long seq = 0;
      boolean autoSeq = false;
      boolean autoAll = false;
      if (idText.equals("*")) {
        autoAll = true;
      } else {
          try {
              String[] parts = idText.split("-");
              if (parts.length != 2) {
                  return "-ERR Invalid stream ID specified as stream command argument\r\n";
              }
              ms = Long.parseLong(parts[0]);
              if (parts[1].equals("*")) {
                  autoSeq = true;
              } else {
                  seq = Long.parseLong(parts[1]);
              }

          } catch (NumberFormatException e) {
              return "-ERR Invalid stream ID specified as stream command argument\r\n";
          }
      }
      if(!autoAll && !autoSeq && ms == 0 && seq == 0){
          return "-ERR The ID specified in XADD must be greater than 0-0\r\n";
      }
      List<String> fields = new ArrayList<>(args.subList(3, args.size()));
      Stream stream = streams.computeIfAbsent(key, k -> new Stream());
      synchronized (stream){
          StreamEntry last = stream.entries.isEmpty() ? null
                  : stream.entries.get(stream.entries.size() - 1);
          if(autoAll){
              long now = System.currentTimeMillis();
              ms = (last == null) ? now : Math.max(now, last.id().ms());
              seq = (last != null && last.id().ms() == ms) ? last.id().seq() + 1 : 0;
          }if(autoSeq){
              if(last == null){
                  seq = (ms == 0) ? 1 : 0;
              }else if(ms == last.id().ms){
                  seq = last.id.seq() + 1;
              }else if(ms > last.id().ms){
                  seq = 0;
              }else {
                  return "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
              }
          }

          StreamId id = new StreamId(ms, seq);
          if(last != null && compareIds(id, last.id()) <= 0){
              return "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
          }
          stream.entries.add(new StreamEntry(id, fields));

      }
      return bulkString(ms + "-" +seq);
  }

  private static void serveWaiter(String key, List<String> list){
      Deque<Waiter> queue = waiters.get(key);
      if(queue == null)return;
      if(!queue.isEmpty() && !list.isEmpty()){
          Waiter w = queue.poll();
          w.value = list.remove(0);
          w.latch.countDown();
      }
  }

  private static String blpopReply(String key, String value){
      return "*2\r\n" + bulkString(key) + bulkString(value);
  }
  private static String bulkString(String s){
      int len = s.getBytes(StandardCharsets.UTF_8).length;
      return "$" + len + "\r\n" + s + "\r\n";
  }
  private static void write(OutputStream out, String response) throws IOException{
      out.write(response.getBytes(StandardCharsets.UTF_8));
      out.flush();
  }
}
