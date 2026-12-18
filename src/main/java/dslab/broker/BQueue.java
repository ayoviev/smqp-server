package dslab.broker;

import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.function.Consumer;

public class BQueue {
    private final String name;
        private final Queue<String> messages = new ConcurrentLinkedQueue<>();
        private final Set<Consumer<String>> subscribers = new CopyOnWriteArraySet<>();

        public BQueue(String name){
            this.name = name;
        }

        public String getName(){
            return name;
        }

        public void addMessage(String message){
            if(!subscribers.isEmpty()){
                subscribers.forEach(sub -> sub.accept(message));
            } else {
                messages.add(message);
            }
        }

        public void addSubscriber(Consumer<String> subscriber){
            subscribers.add(subscriber);
            // deliver all queued messages to the new subscriber
            String msg;
            while((msg = messages.poll()) != null){
                subscriber.accept(msg);
            }
        }

        public void removeSubscriber(Consumer<String> subscriber){
            subscribers.remove(subscriber);
        }
}
