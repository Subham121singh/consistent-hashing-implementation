package consistenthashing;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * A consistent hashing ring with:
 * - Virtual nodes
 * - Optional replication (getN)
 * - Read/write locking for thread-safety
 *
 * T is your node descriptor (e.g., hostname, shard id, client handle).
 */

public class ConsistentHashRing<T> {
    private final TreeMap<Long, T> ring = new TreeMap<>();
    private final Map<T, Integer> vnodeCount = new HashMap<>();
    private final ReadWriteLock readWriteLock = new ReentrantReadWriteLock();

    private final int defaultReplicas;

    public ConsistentHashRing(int defaultReplicas){
        if(defaultReplicas<=0) throw new IllegalArgumentException("Replicas must be greater than 0");
        this.defaultReplicas = defaultReplicas;
    }

    public void addNode(T node){
        addNode(node, defaultReplicas);
    }

    public void addNode(T node, int replicas){
        readWriteLock.writeLock().lock();
        try{
            int existing = vnodeCount.getOrDefault(node, 0);
            int toAdd = Math.max(replicas, 0);
            for(int i=existing; i<existing+toAdd; i++){
                long h = hash64(nodeVNodeKey(node, i));
                ring.put(h, node);
            }
            vnodeCount.put(node, existing+toAdd);
        }
        finally {
            readWriteLock.writeLock().unlock();
        }
    }

    public void removeNode(T node){
        readWriteLock.writeLock().lock();
        try{
            Integer replicas = vnodeCount.remove(node);
            if(replicas == null) return;
            for(int i=0; i<replicas; i++){
                long h = hash64(nodeVNodeKey(node, i));
                ring.remove(h);
            }
        }
        finally {
            readWriteLock.writeLock().unlock();
        }
    }

    // returns single primary node for the given key
    public T get(Object key){
        readWriteLock.readLock().lock();
        try{
            if(ring.isEmpty()) return null;
            long h = hash64(String.valueOf(key));
            Map.Entry<Long, T> e = ring.ceilingEntry(h);
            if(e == null) e = ring.firstEntry();
            return e.getValue();
        }
        finally {
            readWriteLock.readLock().unlock();
        }
    }

    /**
     *
     * @param key
     * @param replicas
     * @return R distinct nodes clockwise on the ring (for replication)
     * if R > distinct nodes, returns all distinct nodes.
     */
    public List<T> getN(Object key, int replicas){
        if(replicas<=0) return Collections.emptyList();
        readWriteLock.readLock().lock();
        try{
            if(ring.isEmpty()) return Collections.emptyList();
            long h = hash64(String.valueOf(key));
            NavigableMap<Long, T> tail = ring.tailMap(h, true);

            LinkedHashSet<T> result = new LinkedHashSet<>();
            for(T n : tail.values()){
                result.add(n);
                if(result.size()>=replicas) return new ArrayList<>(result);
            }
            for(T n : ring.values()){
                result.add(n);
                if(result.size()>=replicas) break;
            }
            return new ArrayList<>(result);
        }
        finally {
            readWriteLock.readLock().unlock();
        }
    }

    /**
     *
     * @return a snapshot of ring points(hashes) in order
     */
    public List<Map.Entry<Long, T>> snapshot(){
        readWriteLock.readLock().lock();
        try{
            return new ArrayList<>(ring.entrySet());
        }
        finally {
            readWriteLock.readLock().unlock();
        }
    }


    /**
     * How many physical nodes are in the ring
     * @return nodeCount
     */
    public int nodeCount(){
        readWriteLock.readLock().lock();
        try{
            return vnodeCount.size();
        }
        finally {
            readWriteLock.readLock().unlock();
        }
    }


    /**
     *
     * @param node
     * @param vnodeIndex
     * @return String nodeName#nodeIndex which is used further for creating hash
     */
    private static String nodeVNodeKey(Object node, int vnodeIndex){
        return node.toString()+"#"+vnodeIndex;
    }

    private static long hash64(String s){
        try{
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(s.getBytes(StandardCharsets.UTF_8));
            ByteBuffer bb = ByteBuffer.wrap(digest);
            return bb.getLong();
        }
        catch (Exception e){
            throw new RuntimeException("Hashing Failed", e);
        }
    }
}
