package dslab.broker;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.net.Socket;

import dslab.ComponentFactory;
import dslab.config.BrokerConfig;

public class Broker implements IBroker {
    private final  BrokerConfig config;
    private final AtomicBoolean running = new AtomicBoolean(false);

    private final ConcurrentHashMap<String, Exchange> exchanges = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, BQueue> queues = new ConcurrentHashMap<>();

    private ExecutorService clientExecutor;
    private ServerSocket serverSocket;

    public Broker(BrokerConfig config) {
        this.config = config;
        // default exchange - routes by queue name
        exchanges.put("default", new Exchange.DefaultExchange("default", queues));
    }

    @Override
    public void run() {
        running.set(true);

        registerAtDNSServer();
        
        try(ServerSocket ss = new ServerSocket(config.port());){
            this.serverSocket = ss;
            this.clientExecutor = Executors.newCachedThreadPool();
            while(running.get()){
                Socket clientSocket = serverSocket.accept();
                clientExecutor.submit(() -> clientHanlder(clientSocket));
            }
        } catch (IOException e){
            throw new RuntimeException("Error starting Broker", e);
        } finally {
            shutdown();
        }
    }
    private void clientHanlder(Socket clientSocket){
        final AtomicReference<Exchange> currentExchange = new AtomicReference<>();
        final AtomicReference<BQueue> currentQueue = new AtomicReference<>();

        try(clientSocket;
            BufferedReader in = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
            PrintWriter out = new PrintWriter(clientSocket.getOutputStream(), true)){
                out.println("ok SMQP");

                String msg;
                while((msg = in.readLine()) != null){
                    String parts[] = msg.trim().split("\\s+");

                    String command = parts[0].toLowerCase();
                    try {
                        switch (command){
                            case "exchange" -> exchangeHandler(parts, currentExchange, out);
                            case "queue" -> queueHandler(parts, currentQueue, out);
                            case "bind" -> bindHandler(parts, currentExchange, currentQueue, out);
                            case "subscribe" -> subscribeHandler(parts, currentQueue, in, out);
                            case "publish" -> publishHandler(parts, currentExchange, msg, out);
                            case "exit" -> {
                                out.println("ok bye"); 
                                return;
                            }
                            default -> out.println("error invalid command");
                    }
                    } catch (Exception e){
                        out.println("error " + e.getMessage());
                    }
                }

        } catch (IOException e){
            System.err.println("Error handling client: " + e.getMessage());
        }
    }

    private void exchangeHandler(String [] parts, AtomicReference<Exchange> currentExchange, PrintWriter out){
        if(parts.length != 3){
            out.println("error usage: exchange <name> <type>");
            return;
        }
        String type = parts[1].toLowerCase();
        String name = parts[2].toLowerCase();

        exchanges.compute(name, (k, existing) -> {
            if(existing != null){
                if(!existing.getType().equals(type)){
                    throw new IllegalArgumentException("exchange already exists with different type");
                }
                currentExchange.set(existing);
                return existing;
            }

            Exchange newExchange = switch(type){
                case "direct" -> new Exchange.DirectExchange(name);
                case "default" -> new Exchange.DefaultExchange(name, queues);
                case "fanout" -> new Exchange.FanoutExchange(name);
                case "topic" -> new Exchange.TopicExchange(name);
                default -> throw new IllegalArgumentException("unknown exchange type");
            };
            currentExchange.set(newExchange);
            return newExchange;
        });
        out.println("ok");
    }

    private void queueHandler(String [] parts, AtomicReference<BQueue> currentQueue, PrintWriter out){
        if(parts.length != 2){
            out.println("error usage: queue <name>");
            return;
        }

        String name = parts[1].toLowerCase();
        BQueue queue = queues.computeIfAbsent(name, BQueue::new);

        currentQueue.set(queue);
        out.println("ok");
    }

    private void bindHandler(String[] parts, AtomicReference<Exchange> exRef, AtomicReference<BQueue> qRef, PrintWriter out){
        if(parts.length != 2){
            out.println("error usage: bind <bindingKey>");
            return;
        }

        Exchange exchange = exRef.get();
        BQueue queue = qRef.get();

        if(exchange == null ) {
            out.println("error no exchange declared");
            return;
        }
        if(queue == null){
            out.println("error no queue declared");
            return;
        }
        exchange.bind(queue, parts[1].toLowerCase());
        out.println("ok");
    }

    private void subscribeHandler(String[] parts, AtomicReference<BQueue> qRef, BufferedReader in, PrintWriter out){
        BQueue queue = qRef.get();
        if (queue == null){
            out.println("error no queue declared");
            return;
        }

        // Define the callback function that the Queue will use to push messages to this client
        Consumer<String> callback = out::println;

        out.println("ok");
        queue.addSubscriber(callback);
        
        try{
            String msg;
            while((msg = in.readLine()) != null){
                if(msg.trim().equalsIgnoreCase("exit")){
                    break;
                }
            }
        } catch (IOException e){
            return;
        } finally {
            // Ensure we remove the subscriber when done
            queue.removeSubscriber(callback);
        }
    }

    private void publishHandler(String[] parts, AtomicReference<Exchange> exRef, String msg, PrintWriter out){
        if(parts.length < 3){
            out.println("error usage: publish <routingKey> <message>");
            return;
        }
        Exchange exchange = exRef.get();
        if (exchange == null){
            out.println("error no exchange declared");
            return;
        }

        String routingKey = parts[1].toLowerCase();
        // Extracting everything after "publish <routingKey>"
        String message = String.join(" ", java.util.Arrays.copyOfRange(parts, 2, parts.length));

        exchange.publish(routingKey, message);
        out.println("ok");

    }

    @Override
    public void shutdown() {
        if(!running.getAndSet(false)){
            return; // already shut down
        }
        if(serverSocket != null && !serverSocket.isClosed()){
            try {
                serverSocket.close();
            } catch (IOException e) {
                System.err.println("Error closing server socket: " + e.getMessage());
            }
            if(clientExecutor != null && !clientExecutor.isShutdown()){
                clientExecutor.shutdownNow();
            }
        }
    }

    private void registerAtDNSServer(){
        
        try(Socket socket = new Socket(config.dnsHost(), config.dnsPort());
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true)){
                String msg = in.readLine();
                if(!msg.equals("ok SDP")){
                    return;
                }

                String ipPort = config.host() + ":" + config.port();
                out.println("register " + config.domain() + " " + ipPort); 
                
            } catch (Exception e){
                System.err.println("Unexpected error registering at DNS server: " + e.getMessage());
            }
            // socket, in, out are closed automatically here
        
    }

    public static void main(String[] args) {
        ComponentFactory.createBroker(args[0]).run();
    }
}
