package com.fulfil.orders;

import java.util.concurrent.TimeUnit;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="fulfil.workers", havingValue="true")
class Jobs {
    private final Saga saga;
    private final Outbox outbox;
    private final Payments payments;
    private final Settings settings;
    private long nextScan;

    Jobs(Saga saga, Outbox outbox, Payments payments, Settings settings) {
        this.saga = saga;
        this.outbox = outbox;
        this.payments = payments;
        this.settings = settings;
    }

    @Scheduled(fixedDelay=25)
    void publish() {
        for (int n=0; n<10 && outbox.publish() > 0; n++) {
            // Drain newly unblocked heads without sleeping between adjacent versions.
        }
    }

    @Scheduled(fixedDelay=30)
    void charge() {
        for (int n=0; n<32; n++) {
            var job = saga.claimPayment();
            if (job.isEmpty()) break;
            payments.dispatch(job.get());
        }
    }

    @Scheduled(fixedDelay=100)
    @SchedulerLock(name="saga-recovery")
    public void recover() {
        if (System.nanoTime() < nextScan) return;
        saga.recover();
        nextScan = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(settings.current().deadlines().recoveryMs());
    }
}
