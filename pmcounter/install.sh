kubectl apply -f rbac.yaml
kubectl apply -f pvc.yaml
kubectl create configmap pmcounter-config --from-file=counters.txt -n rm17sdla1-ns --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap pmcounter-script --from-file=pmcounter.py -n rm17sdla1-ns --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f job.yaml
