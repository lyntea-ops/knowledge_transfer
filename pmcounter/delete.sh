kubectl delete -f job.yaml
kubectl delete -f pvc.yaml
kubectl delete -f rbac.yaml
kubectl delete cm pmcounter-config -n rm17sdla1-ns
kubectl delete cm pmcounter-script -n rm17sdla1-ns
