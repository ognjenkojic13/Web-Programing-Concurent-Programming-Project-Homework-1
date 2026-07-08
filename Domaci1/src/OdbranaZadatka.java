import java.util.List;
import java.util.Scanner;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class OdbranaZadatka {

    private static final long TRAJANJE_ODBRANA_MS = 5000;

    private final int brojStudenata;
    private final ExecutorService executor;
    private final CountDownLatch spremniLatch = new CountDownLatch(3);
    private final CyclicBarrier profesorBarijera = new CyclicBarrier(2);
    private final BlockingQueue<Student> asistentRed = new LinkedBlockingQueue<>();
    private final BlockingQueue<Student> profesorRed = new LinkedBlockingQueue<>();

    private volatile long pocetak;
    private final AtomicInteger sumaOcena = new AtomicInteger(0);

    private static final class Student {
        final String ime;
        final long dolazakMs;

        Student(String ime, long dolazakMs) {
            this.ime = ime;
            this.dolazakMs = dolazakMs;
        }
    }

    public OdbranaZadatka(int brojStudenata) {
        this.brojStudenata = brojStudenata;
        this.executor = Executors.newFixedThreadPool(brojStudenata + 3, new ImenovaniThreadFactory());
    }

    public void pokreni() throws InterruptedException {
        executor.execute(this::asistentZadatak);
        executor.execute(this::profesorZadatak);
        executor.execute(this::profesorZadatak);

        spremniLatch.await();
        pocetak = System.currentTimeMillis();

        for (int i = 0; i < brojStudenata; i++) {
            executor.execute(this::studentZadatak);
        }

        Thread.sleep(TRAJANJE_ODBRANA_MS);

        executor.shutdownNow();
        if (!executor.awaitTermination(2, TimeUnit.SECONDS)) {
            System.out.println("Upozorenje: neke niti se nisu na vreme zavrsile.");
        }

        ispisiNeodbranjeneStudente(asistentRed);
        ispisiNeodbranjeneStudente(profesorRed);

        ispisiProsek();
    }

    private void studentZadatak() {
        try {
            long dolazakDelay = ThreadLocalRandom.current().nextLong(1, 1001);
            Thread.sleep(dolazakDelay);

            long dolazak = System.currentTimeMillis() - pocetak;
            String ime = Thread.currentThread().getName();
            Student student = new Student(ime, dolazak);

            boolean kodProfesora = ThreadLocalRandom.current().nextBoolean();
            if (kodProfesora) {
                profesorRed.put(student);
            } else {
                asistentRed.put(student);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void asistentZadatak() {
        spremniLatch.countDown();
        try {
            while (!Thread.currentThread().isInterrupted()) {
                Student student = asistentRed.take();
                obradiOdbranu(student, Thread.currentThread().getName());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void profesorZadatak() {
        spremniLatch.countDown();
        Student trenutniStudent = null;
        try {
            while (!Thread.currentThread().isInterrupted()) {
                trenutniStudent = profesorRed.take();
                profesorBarijera.await();
                obradiOdbranu(trenutniStudent, Thread.currentThread().getName());
                trenutniStudent = null;
            }
        } catch (InterruptedException | BrokenBarrierException e) {
            Thread.currentThread().interrupt();
            if (trenutniStudent != null) {
                ispisiNeodbranjenogStudenta(trenutniStudent);
            }
        }
    }

    private void obradiOdbranu(Student student, String imeNitiProfAsist) {
        long pocetakOdbraneMs = System.currentTimeMillis() - pocetak;
        long ttc = ThreadLocalRandom.current().nextLong(500, 1001);

        try {
            Thread.sleep(ttc);
            int ocena = ThreadLocalRandom.current().nextInt(5, 11);

            sumaOcena.addAndGet(ocena);

            System.out.printf(
                    "Thread: %s Arrival: %dms Prof: %s TTC: %d:%d Score: %d%n",
                    student.ime, student.dolazakMs, imeNitiProfAsist, ttc, pocetakOdbraneMs, ocena);
        } catch (InterruptedException e) {
            System.out.printf(
                    "Thread: %s Arrival: %dms Prof: %s TTC: %d:%d Score: PREKINUTO%n",
                    student.ime, student.dolazakMs, imeNitiProfAsist, ttc, pocetakOdbraneMs);
            Thread.currentThread().interrupt();
        }
    }

    private void ispisiNeodbranjeneStudente(BlockingQueue<Student> red) {
        List<Student> preostali = new java.util.ArrayList<>();
        red.drainTo(preostali);
        for (Student student : preostali) {
            ispisiNeodbranjenogStudenta(student);
        }
    }

    private void ispisiNeodbranjenogStudenta(Student student) {
        System.out.printf(
                "Thread: %s Arrival: %dms Prof: - TTC: -:- Score: NIJE_ODBRANIO%n",
                student.ime, student.dolazakMs);
    }

    private void ispisiProsek() {
        int suma = sumaOcena.get();
        double prosek = brojStudenata > 0 ? (double) suma / brojStudenata : 0.0;
        System.out.printf("Prosecna ocena: %.2f%n", prosek);
    }

    private static final class ImenovaniThreadFactory implements ThreadFactory {
        private final AtomicInteger brojac = new AtomicInteger(0);

        @Override
        public Thread newThread(Runnable r) {
            int redniBroj = brojac.getAndIncrement();
            String ime;
            if (redniBroj == 0) {
                ime = "Asistent";
            } else if (redniBroj == 1) {
                ime = "Profesor-1";
            } else if (redniBroj == 2) {
                ime = "Profesor-2";
            } else {
                ime = "Student-" + (redniBroj - 2);
            }
            return new Thread(r, ime);
        }
    }

    public static void main(String[] args) throws InterruptedException {
        Scanner scanner = new Scanner(System.in);
        System.out.print("Unesite broj studenata: ");
        int brojStudenata = scanner.nextInt();
        scanner.close();

        new OdbranaZadatka(brojStudenata).pokreni();
    }
}
