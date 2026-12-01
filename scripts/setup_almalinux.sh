#!/usr/bin/env bash
# Preparation d'AlmaLinux 8/9 pour la plateforme (Docker CE, SELinux, sysctl, pare-feu).
# Usage : bash scripts/setup_almalinux.sh   (depuis la racine du depot, utilisateur avec sudo)
set -euo pipefail

echo "==> 1/6 Paquets de base"
sudo dnf -y install dnf-plugins-core make git unzip curl

echo "==> 2/6 Docker CE (le depot 'rhel' de Docker convient a AlmaLinux)"
sudo dnf -y remove podman-docker 2>/dev/null || true   # evite le conflit avec la commande `docker`
if ! command -v docker >/dev/null; then
  sudo dnf config-manager --add-repo https://download.docker.com/linux/rhel/docker-ce.repo
  sudo dnf -y install docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
fi
sudo systemctl enable --now docker
sudo usermod -aG docker "$USER"

echo "==> 3/6 vm.max_map_count (Elasticsearch)"
echo 'vm.max_map_count=262144' | sudo tee /etc/sysctl.d/99-fraud-platform.conf >/dev/null
sudo sysctl --system >/dev/null

echo "==> 4/6 SELinux : etiqueter le depot pour les montages de volumes"
if command -v getenforce >/dev/null && [ "$(getenforce)" != "Disabled" ]; then
  sudo chcon -Rt container_file_t "$(pwd)"
fi

echo "==> 5/6 Pare-feu (uniquement utile pour acceder aux interfaces depuis une AUTRE machine)"
if systemctl is-active --quiet firewalld; then
  for p in 8501 8000 3000 5000 8080 9001; do sudo firewall-cmd --permanent --add-port=${p}/tcp >/dev/null; done
  sudo firewall-cmd --reload
  sudo systemctl restart docker   # firewalld --reload efface les regles iptables/nft de Docker
fi

echo "==> 6/6 Ressources"
free -h | sed -n '1,2p'; df -h . | tail -1
echo
echo "OK. DECONNECTE-TOI puis reconnecte-toi (groupe docker), puis : make env && make up-core"
