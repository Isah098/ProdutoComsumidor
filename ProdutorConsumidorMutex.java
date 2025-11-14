import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.Random;


// Maria Isabela Oliveira Nogueira, Janaína Amorim Mota, Valesca Juliana Silveira Ferreira Nunes.


/*1.O semáforo é um mecanismo usado para controlar o acesso de processos a recursos compartilhados. 
    O semáforo binário funciona como uma porta: ele só pode ter os valores 0 ou 1, permitindo que apenas um processo entre na seção crítica por vez. 
    É usado principalmente para garantir exclusão mútua. 
    Já o semáforo contador funciona como uma fila de ingressos: ele possui um valor inteiro que representa quantos recursos idênticos estão disponíveis. 
    Cada processo que precisa usar o recurso pega um ingresso, diminuindo o contador, e quando termina devolve, aumentando o contador. 
    Assim, o semáforo binário controla o acesso a um único recurso, enquanto o semáforo contador controla vários recursos ao mesmo tempo.*/

public class ProdutorConsumidorMutex {

    private static final int BUFFER_SIZE = 5;
    private static final int[] buffer = new int[BUFFER_SIZE];
    private static int count = 0; 
    private static int in = 0;    
    private static int out = 0;   

    
    private static final Lock mutex = new ReentrantLock();
    private static final Condition bufferCheio = mutex.newCondition();
    private static final Condition bufferVazio = mutex.newCondition();

    public static void main(String[] args) {

        Thread produtor = new Thread(new Produtor());
        Thread consumidor = new Thread(new Consumidor());
        produtor.start();
        consumidor.start();
    }

    static class Produtor implements Runnable {
        private final Random random = new Random();
        @Override
        public void run() {
            while (true) {
                try {
                    Thread.sleep(random.nextInt(1000) + 200); 
                    int item = random.nextInt(100) + 1;
                    mutex.lock(); 

                    while (count == BUFFER_SIZE) {
                        bufferCheio.await(); 
                    }
                    buffer[in] = item;
                    in = (in + 1) % BUFFER_SIZE;
                    count++;

                    System.out.println("Produtor produziu: " + item + " | Buffer: " + count);

                    bufferVazio.signal(); 

                } catch (InterruptedException e) {
                    return;
                } finally {
                    mutex.unlock();
                }
            }
        }
    }

    static class Consumidor implements Runnable {
        private final Random random = new Random();

        @Override
        public void run() {
            while (true) {
                try {
                    Thread.sleep(random.nextInt(1500) + 300);
                    mutex.lock(); 

                    while (count == 0) {
                        bufferVazio.await();
                    }
                    int item = buffer[out];
                    out = (out + 1) % BUFFER_SIZE;
                    count--;
                    System.out.println("Consumidor consumiu: " + item + " | Buffer: " + count);
                    bufferCheio.signal();

                } catch (InterruptedException e) {
                    return;
                } finally {
                    mutex.unlock();
                }
            }
        }
    }
}