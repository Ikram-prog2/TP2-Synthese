package ma.formation.msa.tpjms.consumer;

import ma.formation.msa.tpjms.model.Commande;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jms.annotation.JmsListener;
import org.springframework.stereotype.Component;

@Component
public class CommandeConsumer {

    private static final Logger log =
            LoggerFactory.getLogger(CommandeConsumer.class);

    @JmsListener(destination = "${app.queue.commandes}")
    public void recevoirCommande(Commande commande) {

        log.info("[CONSUMER] Commande recue : {}", commande);

        if (commande.getMontant() == null ||
                commande.getMontant().signum() < 0) {

            log.error("[ERREUR] Montant invalide : {}",
                    commande.getId());

            throw new IllegalArgumentException(
                    "Montant invalide : " + commande.getId());
        }

        log.info("[SUCCESS] Commande {} traitee pour {}",
                commande.getId(), commande.getClient());
    }

    @JmsListener(
            destination = "${app.topic.notifications}",
            containerFactory = "topicListenerFactory")
    public void abonneEmail(String message) {
        log.info("[EMAIL] Notification recue : {}", message);
    }

    @JmsListener(
            destination = "${app.topic.notifications}",
            containerFactory = "topicListenerFactory")
    public void abonneSms(String message) {
        log.info("[SMS] Notification recue : {}", message);
    }
}
